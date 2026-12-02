//! Causal launch features extracted from public launch research.
//! Descriptive features only; never include future observations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreatorLaunch { pub creator: String, pub observed_at_ms: u64, pub signature: String }

/// Count distinct launches by creator in the preceding window; exclude same-time/future events.
pub fn creator_prior_launches(creator: &str, launch_at_ms: u64, history: &[CreatorLaunch], lookback_ms: u64) -> u32 {
    if creator.is_empty() || lookback_ms == 0 { return 0; }
    let start = launch_at_ms.saturating_sub(lookback_ms);
    let mut signatures = std::collections::HashSet::new();
    for event in history {
        if event.creator == creator && event.observed_at_ms >= start && event.observed_at_ms < launch_at_ms && !event.signature.is_empty() {
            signatures.insert(event.signature.as_str());
        }
    }
    signatures.len().min(u32::MAX as usize) as u32
}

/// Preserve a normalized metadata hostname as a feature only; it is not a trust signal.
pub fn normalize_metadata_host(host: Option<&str>) -> Option<String> {
    let raw = host?.trim().trim_end_matches('.').to_ascii_lowercase();
    if raw.is_empty() || raw.len() > 253 || raw.contains('/') || raw.contains('@') { return None; }
    let host = raw.split(':').next().unwrap_or("");
    if host.is_empty() || !host.contains('.') { return None; }
    Some(host.to_string())
}
#[cfg(test)]
mod tests {
 use super::*;
 fn e(c:&str,t:u64,s:&str)->CreatorLaunch{CreatorLaunch{creator:c.into(),observed_at_ms:t,signature:s.into()}}
 #[test] fn counts_only_prior_launches(){let h=vec![e("A",1000,"1"),e("A",2000,"2"),e("A",3600001,"future"),e("B",2500,"other")];assert_eq!(creator_prior_launches("A",3600000,&h,3600000),2);}
 #[test] fn excludes_same_time_and_future(){let h=vec![e("A",100,"same"),e("A",101,"future")];assert_eq!(creator_prior_launches("A",100,&h,60000),0);}
 #[test] fn deduplicates_signatures(){let h=vec![e("A",10,"dup"),e("A",20,"dup")];assert_eq!(creator_prior_launches("A",30,&h,60000),1);}
 #[test] fn normalizes_host(){assert_eq!(normalize_metadata_host(Some(" IPFS.IO. ")),Some("ipfs.io".into()));assert_eq!(normalize_metadata_host(Some("https://ipfs.io/x")),None);assert_eq!(normalize_metadata_host(Some("")),None);}
}