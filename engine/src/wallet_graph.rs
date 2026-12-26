//! Time-aware wallet/token relationship graph.
//! Edges represent observed evidence; heuristic clusters are never asserted as common ownership.
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum EntityKind { Wallet, Token, Creator, Pool }

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct EntityId(pub String);

#[derive(Clone, Debug, PartialEq)]
pub struct GraphNode {
    pub id: EntityId,
    pub kind: EntityKind,
    pub first_seen_ms: u64,
    pub last_seen_ms: u64,
    pub label: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Relation {
    Created,
    Bought,
    Sold,
    FundedBy,
    ClusterCandidate,
    TradesIn,
    MigratedTo,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Evidence {
    pub provider_id: String,
    pub signature: String,
    pub slot: u64,
    pub observed_at_ms: u64,
    pub confidence: f32,
    pub amount_quote: Option<f64>,
    pub note: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct GraphEdge {
    pub from: EntityId,
    pub to: EntityId,
    pub relation: Relation,
    pub first_seen_ms: u64,
    pub last_seen_ms: u64,
    pub event_count: u64,
    pub amount_quote_total: f64,
    pub confidence: f32,
    pub evidence: Vec<Evidence>,
}

impl GraphEdge {
    /// Number of distinct provider attestations for the canonical chain event.
    /// This is provenance coverage, not an assertion that providers are statistically independent.
    pub fn provider_count(&self) -> usize {
        self.evidence.iter().map(|item| item.provider_id.as_str())
            .collect::<BTreeSet<_>>().len()
    }

    pub fn has_provider_quorum(&self, minimum: usize) -> bool {
        minimum > 0 && self.provider_count() >= minimum
    }
}

#[derive(Clone, Debug, Default)]
pub struct WalletGraph {
    nodes: BTreeMap<EntityId, GraphNode>,
    edges: BTreeMap<(EntityId, EntityId, Relation), GraphEdge>,
    /// Canonical event identity maps to exactly one relationship. Provider
    /// observations are tracked separately so quorum evidence is retained
    /// without double-counting event volume.
    seen_events: BTreeMap<(String, u32), (EntityId, EntityId, Relation)>,
    seen_provider_events: BTreeSet<(String, u32, String)>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum GraphError { EmptyId, EmptyProvider, EmptySignature, InvalidConfidence, InvalidAmount, ConflictingDuplicateEvent, ConflictingProviderAttestation }

impl WalletGraph {
    pub fn upsert_node(&mut self, node: GraphNode) -> Result<(), GraphError> {
        if node.id.0.trim().is_empty() { return Err(GraphError::EmptyId); }
        match self.nodes.get_mut(&node.id) {
            Some(existing) => {
                if existing.kind != node.kind { return Err(GraphError::EmptyId); }
                existing.first_seen_ms = existing.first_seen_ms.min(node.first_seen_ms);
                existing.last_seen_ms = existing.last_seen_ms.max(node.last_seen_ms);
                if existing.label.is_none() { existing.label = node.label; }
            }
            None => { self.nodes.insert(node.id.clone(), node); }
        }
        Ok(())
    }

    /// Add one observed relationship.
    ///
    /// The canonical event is counted once by (signature,event_index), while
    /// each provider's attestation is retained independently. A second
    /// provider observation therefore enriches provenance without inflating
    /// event counts or quote-volume totals.
    pub fn observe(
        &mut self, from: EntityId, to: EntityId, relation: Relation,
        event_index: u32, evidence: Evidence,
    ) -> Result<bool, GraphError> {
        if from.0.trim().is_empty() || to.0.trim().is_empty() { return Err(GraphError::EmptyId); }
        if evidence.provider_id.trim().is_empty() { return Err(GraphError::EmptyProvider); }
        if evidence.signature.trim().is_empty() { return Err(GraphError::EmptySignature); }
        if !evidence.confidence.is_finite() || !(0.0..=1.0).contains(&evidence.confidence) {
            return Err(GraphError::InvalidConfidence);
        }
        let amount = evidence.amount_quote.unwrap_or(0.0);
        if !amount.is_finite() || amount < 0.0 { return Err(GraphError::InvalidAmount); }
        let event_id = (evidence.signature.clone(), event_index);
        let provider_id = evidence.provider_id.clone();
        let provider_event_id = (event_id.0.clone(), event_index, provider_id);
        let edge_key = (from.clone(), to.clone(), relation.clone());

        if let Some(existing_key) = self.seen_events.get(&event_id) {
            if existing_key != &edge_key {
                return Err(GraphError::ConflictingDuplicateEvent);
            }
            if self.seen_provider_events.contains(&provider_event_id) {
                let edge = self.edges.get(existing_key)
                    .ok_or(GraphError::ConflictingDuplicateEvent)?;
                let prior = edge.evidence.iter()
                    .find(|item| item.provider_id == evidence.provider_id)
                    .ok_or(GraphError::ConflictingDuplicateEvent)?;
                // Re-delivery from one provider is idempotent only when the
                // canonical slot, amount and confidence agree. A provider
                // cannot silently rewrite an already accepted attestation.
                if prior.slot != evidence.slot
                    || prior.amount_quote != evidence.amount_quote
                    || prior.confidence != evidence.confidence {
                    return Err(GraphError::ConflictingProviderAttestation);
                }
                return Ok(false);
            }
            self.seen_provider_events.insert(provider_event_id);
            let edge = self.edges.get_mut(existing_key)
                .ok_or(GraphError::ConflictingDuplicateEvent)?;
            edge.first_seen_ms = edge.first_seen_ms.min(evidence.observed_at_ms);
            edge.last_seen_ms = edge.last_seen_ms.max(evidence.observed_at_ms);
            edge.confidence = edge.confidence.max(evidence.confidence);
            // Preserve provider-specific amounts as evidence. Do not add them
            // to the canonical edge total: that would double-count one swap.
            edge.evidence.push(evidence);
            return Ok(false);
        }

        self.seen_events.insert(event_id.clone(), edge_key.clone());
        self.seen_provider_events.insert(provider_event_id);
        let edge = self.edges.entry(edge_key).or_insert_with(|| GraphEdge {
            from, to, relation, first_seen_ms: evidence.observed_at_ms,
            last_seen_ms: evidence.observed_at_ms, event_count: 0,
            amount_quote_total: 0.0, confidence: evidence.confidence, evidence: Vec::new(),
        });
        edge.first_seen_ms = edge.first_seen_ms.min(evidence.observed_at_ms);
        edge.last_seen_ms = edge.last_seen_ms.max(evidence.observed_at_ms);
        edge.event_count += 1;
        edge.amount_quote_total += amount;
        edge.confidence = edge.confidence.max(evidence.confidence);
        edge.evidence.push(evidence);
        Ok(true)
    }

    pub fn node(&self, id: &EntityId) -> Option<&GraphNode> { self.nodes.get(id) }
    pub fn nodes(&self) -> Vec<&GraphNode> { self.nodes.values().collect() }
    pub fn edges(&self) -> Vec<&GraphEdge> { self.edges.values().collect() }
    pub fn edges_for(&self, id: &EntityId) -> Vec<&GraphEdge> {
        self.edges.values().filter(|e| &e.from == id || &e.to == id).collect()
    }
    pub fn node_count(&self) -> usize { self.nodes.len() }
    pub fn edge_count(&self) -> usize { self.edges.len() }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn ev(sig:&str, at:u64, amount:f64)->Evidence {
        Evidence { provider_id:"geyser-a".into(), signature:sig.into(), slot:10,
            observed_at_ms:at, confidence:0.9, amount_quote:Some(amount), note:None }
    }
    fn node(id:&str, kind:EntityKind)->GraphNode {
        GraphNode { id:EntityId(id.into()), kind, first_seen_ms:1, last_seen_ms:1, label:None }
    }
    #[test] fn second_provider_attestation_is_retained_without_double_counting() {
        let mut g=WalletGraph::default();
        let from=EntityId("wallet:a".into());
        let to=EntityId("token:x".into());
        let mut first=ev("same-tx",100,2.0);
        first.provider_id="rpc-a".into();
        let mut second=ev("same-tx",101,2.0);
        second.provider_id="rpc-b".into();
        assert!(g.observe(from.clone(),to.clone(),Relation::Bought,3,first).unwrap());
        assert!(!g.observe(from,to,Relation::Bought,3,second).unwrap());
        let edge=g.edges()[0];
        assert_eq!(edge.event_count,1);
        assert_eq!(edge.amount_quote_total,2.0);
        assert_eq!(edge.evidence.len(),2);
        assert_eq!(edge.evidence.iter().map(|e|e.provider_id.as_str()).collect::<BTreeSet<_>>(),
                   BTreeSet::from(["rpc-a","rpc-b"]));
    }

    #[test] fn same_provider_cannot_rewrite_canonical_attestation() {
        let mut g=WalletGraph::default();
        let from=EntityId("wallet:a".into());
        let to=EntityId("token:x".into());
        assert!(g.observe(from.clone(),to.clone(),Relation::Bought,3,ev("same-tx",100,2.0)).unwrap());
        let mut conflict=ev("same-tx",101,3.0);
        conflict.slot=11;
        assert_eq!(
            g.observe(from,to,Relation::Bought,3,conflict),
            Err(GraphError::ConflictingProviderAttestation)
        );
        assert_eq!(g.edges()[0].event_count,1);
        assert_eq!(g.edges()[0].evidence.len(),1);
    }

    #[test] fn provider_quorum_counts_distinct_attesters_not_duplicate_events() {
        let mut g=WalletGraph::default();
        let from=EntityId("wallet:a".into());
        let to=EntityId("token:x".into());
        let mut first=ev("same-tx",100,2.0);
        first.provider_id="rpc-a".into();
        let mut second=ev("same-tx",100,2.0);
        second.provider_id="rpc-b".into();
        g.observe(from.clone(),to.clone(),Relation::Bought,3,first).unwrap();
        g.observe(from,to,Relation::Bought,3,second).unwrap();
        let edge=g.edges()[0];
        assert_eq!(edge.provider_count(),2);
        assert!(edge.has_provider_quorum(2));
        assert!(!edge.has_provider_quorum(3));
        assert!(!edge.has_provider_quorum(0));
    }

    #[test] fn duplicate_event_with_conflicting_relationship_fails_closed() {
        let mut g=WalletGraph::default();
        let first=ev("same-tx",100,2.0);
        assert!(g.observe(EntityId("wallet:a".into()),EntityId("token:x".into()),
                          Relation::Bought,3,first).unwrap());
        let mut second=ev("same-tx",101,2.0);
        second.provider_id="rpc-b".into();
        assert_eq!(g.observe(EntityId("wallet:a".into()),EntityId("token:y".into()),
                             Relation::Bought,3,second),
                   Err(GraphError::ConflictingDuplicateEvent));
    }

    #[test] fn stores_time_aware_nodes_and_relationships() {
        let mut g=WalletGraph::default();
        g.upsert_node(node("wallet:a",EntityKind::Wallet)).unwrap();
        g.upsert_node(node("token:x",EntityKind::Token)).unwrap();
        assert!(g.observe(EntityId("wallet:a".into()),EntityId("token:x".into()),Relation::Bought,0,ev("sig-a",100,2.0)).unwrap());
        assert_eq!(g.edge_count(),1);
        assert_eq!(g.edges()[0].amount_quote_total,2.0);
    }
    #[test] fn deduplicates_same_chain_event() {
        let mut g=WalletGraph::default();
        let args=(EntityId("w".into()),EntityId("t".into()),Relation::Bought);
        assert!(g.observe(args.0.clone(),args.1.clone(),args.2.clone(),1,ev("same",10,1.0)).unwrap());
        assert!(!g.observe(args.0,args.1,args.2,1,ev("same",10,1.0)).unwrap());
        assert_eq!(g.edge_count(),1);
    }
    #[test] fn merges_amount_and_temporal_bounds() {
        let mut g=WalletGraph::default();
        let (a,b)=(EntityId("w".into()),EntityId("t".into()));
        g.observe(a.clone(),b.clone(),Relation::Sold,0,ev("s1",200,2.0)).unwrap();
        g.observe(a,b,Relation::Sold,0,ev("s2",100,3.0)).unwrap();
        let e=g.edges()[0]; assert_eq!(e.first_seen_ms,100); assert_eq!(e.last_seen_ms,200);
        assert_eq!(e.amount_quote_total,5.0); assert_eq!(e.event_count,2);
    }
    #[test] fn rejects_invalid_confidence_and_amount() {
        let mut g=WalletGraph::default();
        let mut e=ev("x",1,1.0); e.confidence=f32::NAN;
        assert_eq!(g.observe(EntityId("a".into()),EntityId("b".into()),Relation::FundedBy,0,e),Err(GraphError::InvalidConfidence));
        let mut e=ev("y",1,1.0); e.amount_quote=Some(-1.0);
        assert_eq!(g.observe(EntityId("a".into()),EntityId("b".into()),Relation::FundedBy,0,e),Err(GraphError::InvalidAmount));
    }
    #[test] fn exposes_neighborhood_for_traceability() {
        let mut g=WalletGraph::default();
        g.observe(EntityId("w".into()),EntityId("t".into()),Relation::Bought,0,ev("s1",1,1.0)).unwrap();
        g.observe(EntityId("w".into()),EntityId("p".into()),Relation::FundedBy,0,ev("s2",2,1.0)).unwrap();
        assert_eq!(g.edges_for(&EntityId("w".into())).len(),2);
    }
    #[test] fn cluster_candidate_is_not_labelled_as_proven_ownership() {
        let mut g=WalletGraph::default();
        g.observe(EntityId("w1".into()),EntityId("w2".into()),Relation::ClusterCandidate,0,ev("s1",1,0.0)).unwrap();
        assert_eq!(g.edges()[0].relation,Relation::ClusterCandidate);
        assert_eq!(g.edges()[0].confidence,0.9);
    }
}
