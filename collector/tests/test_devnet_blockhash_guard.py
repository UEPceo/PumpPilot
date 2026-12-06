import unittest
from unittest.mock import AsyncMock, patch

from collector.devnet_blockhash_guard import (
    DevnetBlockhashGuardError,
    check_devnet_blockhash_freshness,
)


class DevnetBlockhashGuardTests(unittest.IsolatedAsyncioTestCase):
    async def test_accepts_fresh_blockhash_with_dual_rpc_agreement(self):
        with patch(
            "collector.devnet_blockhash_guard._fetch_block_height",
            new=AsyncMock(side_effect=[1000, 1001]),
        ):
            result = await check_devnet_blockhash_freshness(
                object(), "https://rpc-a.example", "https://rpc-b.example", "1010",
            )
        self.assertEqual(result["remaining_blocks"], 9)
        self.assertEqual(result["provider_delta"], 1)
        self.assertFalse(result["signing_permitted"])

    async def test_rejects_expired_blockhash(self):
        with patch(
            "collector.devnet_blockhash_guard._fetch_block_height",
            new=AsyncMock(side_effect=[1010, 1009]),
        ):
            with self.assertRaisesRegex(DevnetBlockhashGuardError, "devnet_blockhash_expired"):
                await check_devnet_blockhash_freshness(
                    object(), "https://rpc-a.example", "https://rpc-b.example", 1010,
                )

    async def test_rejects_blockhash_inside_safety_margin(self):
        with patch(
            "collector.devnet_blockhash_guard._fetch_block_height",
            new=AsyncMock(side_effect=[1006, 1006]),
        ):
            with self.assertRaisesRegex(
                DevnetBlockhashGuardError, "devnet_blockhash_expiry_too_close"
            ):
                await check_devnet_blockhash_freshness(
                    object(), "https://rpc-a.example", "https://rpc-b.example", 1010,
                )

    async def test_rejects_provider_disagreement(self):
        with patch(
            "collector.devnet_blockhash_guard._fetch_block_height",
            new=AsyncMock(side_effect=[1000, 1004]),
        ):
            with self.assertRaisesRegex(
                DevnetBlockhashGuardError, "devnet_block_height_provider_disagreement"
            ):
                await check_devnet_blockhash_freshness(
                    object(), "https://rpc-a.example", "https://rpc-b.example", 1010,
                )

    async def test_rejects_duplicate_or_non_https_rpc_hosts(self):
        with self.assertRaisesRegex(
            DevnetBlockhashGuardError, "devnet_blockhash_independent_rpcs_required"
        ):
            await check_devnet_blockhash_freshness(
                object(), "https://same.example/a", "https://same.example/b", 1010,
            )
        with self.assertRaisesRegex(
            DevnetBlockhashGuardError, "devnet_blockhash_https_rpcs_required"
        ):
            await check_devnet_blockhash_freshness(
                object(), "http://rpc-a.example", "https://rpc-b.example", 1010,
            )

    async def test_rejects_invalid_expiry_and_margin(self):
        for value in (None, 0, -1, True, "1.5", "abc"):
            with self.subTest(value=value):
                with self.assertRaisesRegex(
                    DevnetBlockhashGuardError, "devnet_last_valid_block_height_invalid"
                ):
                    await check_devnet_blockhash_freshness(
                        object(), "https://rpc-a.example", "https://rpc-b.example", value,
                    )
        with patch(
            "collector.devnet_blockhash_guard._fetch_block_height",
            new=AsyncMock(side_effect=[1000, 1000]),
        ):
            with self.assertRaisesRegex(
                DevnetBlockhashGuardError, "devnet_block_height_margin_invalid"
            ):
                await check_devnet_blockhash_freshness(
                    object(), "https://rpc-a.example", "https://rpc-b.example", 1010,
                    min_remaining_blocks=0,
                )


if __name__ == "__main__":
    unittest.main()
