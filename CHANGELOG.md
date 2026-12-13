# Changelog

All notable changes to ALICE-Queue will be documented in this file.

## [Unreleased]

### Security
- 共有の `scripts/advisory_hold_guard.py` と試験を ALICE-Law 616619e の版にした 保留に `lock` (root 以外の追跡している Cargo.lock) を書くとその lock で版・依存元・他の版を照合し、`.cargo/audit.toml` に同じ lock と同じ日付を名指しする行を求める この repo の保留は変わらない (0 件) `.github/shared-files-pin` も 616619e へ
- serde / serde_core / serde_derive を 1.0.229 から 1.0.230 へ (1.0.229 が取り下げられた、Cargo.lock、他の依存は動かしていない)
- serde_json を 1.0.154 から 1.0.157 へ (RUSTSEC-2026-0649 / RUSTSEC-2026-0650、Cargo.lock 1 個、他の依存は動かしていない)
- 依存: alice-sign を 0.3 に上げた 公開鍵は読む時に検査され (曲線上に無い点・正規でない符号化・位数の小さい点を拒む)、`KeyPair::from_seed` は seed を参照で取る 鍵・署名の byte 列は同じ
- 依存: alice-sign を 0.2 に上げた (ed25519-dalek 3 / curve25519-dalek 5.1.0) RUSTSEC-2026-0620 (curve25519-dalek 4.x の AVX-512 backend の scalar 乗算) の版を解決から外す 鍵・署名の byte 列は同じ (alice-sign の golden で固定)

### Security
- bincode 1.3.3 (RUSTSEC-2025-0141) の保留を消し、`deny.toml` の ignore を空にした alice-text 3.0.0 は bincode を引かない (保存する payload は alice-serial の bincode1) `scripts/no_bincode_in_graph.sh` が全 feature (`text` を含む) の依存 graph に bincode が入ると落ちる (0 package も落ちる)、`security-audit.yml` の cargo deny の job で走る
- `deny.toml`: alice-text 3.0.0 が引く alice-serial (LicenseRef-Proprietary、git branch main) を license の例外と allow-git に足した
- `scripts/advisory_hold_guard.py` / `scripts/test_advisory_hold_guard.py` を共有の新しい版にした (保留ごとの `reason` と `until_release`、`scope = "lock-only"`、77 通り) 保留が 0 件の時は deny.toml / .cargo/audit.toml / cargo audit の行が何も無視しないことを検査する
- `scripts/advisory_holds.toml`: bincode 1.3.3 (RUSTSEC-2025-0141) の保留の期限を 2026-11-14 から 2026-11-22 へ (延長は 1 度だけ) 置き換えの alice-text 3.0.0 (28de466、bincode を alice-serial の bincode1 に) は用意できており、この repository が 3 を受け取れるようになった後に着地する 3 へ上げる relock でこの保留を消す
- `scripts/advisory_hold_guard.py` (試験も、他の repo と同じ中身) を新しい版にした: 保留の期限は今日から 21 日以内、`deny.toml` は `unused-ignored-advisory = "deny"`、`cargo audit --ignore` の id は保留にあるものだけ `.github/actions/alice-siblings` も同じ版にした (`list:` の追加)
- `.github/alice-siblings` の ALICE-Text を 2b4449be に上げた (zstd の要求を 0.14.3 にした版: RUSTSEC-2026-0391 / RUSTSEC-2026-0398、`text` feature で引く zstd 0.13.3 / zstd-safe 7.3.0 が `cargo deny` の advisories で拒まれていた)
- CI: `security-audit.yml` を追加 `.github/alice-siblings` に固定した実物の sibling (Crypto / Text / Zip) と毎回新しい解決で `cargo audit` と `cargo deny --all-features check all` を走らせ、解決と deny の graph がこの crate と path の sibling を全て含むこと (0 件は失敗) を検査する 週次は金曜 02:53 UTC
- bincode 1.3.3 (RUSTSEC-2025-0141、unmaintained、alice-text 経由) は `scripts/advisory_holds.toml` の期限付きの保留 (2026-11-14 まで) とし、`scripts/advisory_hold_guard.py` が版と依存元の一致と期限を検査する それ以外の勧告は保留せず失敗する
- `deny.toml`: alice-queue と alice-crypto を crate 単位の exception で許可、alice-crypto が固定 commit で取る ALICE-Sign の git source を許可

### Changed
- 依存: alice-text の要求を 4 にした (4.0.0 の Cargo.lock) 既定の feature を外し `codec` を明示する
- 依存: alice-text の要求を `>=3, <5` (既定の feature) にした 3.0.0 と 4.0.0 のどちらでも build できる (4.0.0 では既定の `codec` が圧縮の API を有効にする)
- CI: 公開文の検査 (`scripts/public_text.sh` / `.github/workflows/public-text.yml` / `scripts/test_public_text.py`) を ALICE-Audit の版にそろえ、検査器の pin を ALICE-Law a5824065 に上げた 枝の最初の push はその push が新しく公開する commit だけを読む
- 依存: alice-text の要求を `"3"` にした (3.0.0、多言語表の map は順序付き、payload の byte は同じ) `text` feature の試験 152 件が 3.0.0 で通る
- 依存: alice-text の要求を `">=2.0.0, <4"` に広げる (ALICE-Text 3.0.0 への移行の橋、解決は 2 のまま) Text 3.0.0 は保存する payload を alice-serial の bincode1 で書き (byte は同じ)、多言語表の map を順序付きにする この crate が使う範囲は 3.0.0 で build と試験が通る (`text` feature、152 件)
- `deny.toml`: 隣の ALICE-Text (2b4449be) が LicenseRef-Proprietary になり alice-zip を git で引くので、alice-text の license の例外 (LicenseRef-Proprietary) と allow-git の ALICE-Zip を足した (alice-zip は Text が引く rev でも隣の checkout でも Apache-2.0 で、既に allow にある) この crate も LicenseRef-Proprietary なので依存の向きは変わらない
- CI: `.github/actions/alice-siblings/action.yml` を共有の版 (ALICE-Analytics の main と同じ bytes) に揃える `.github/alice-siblings-private` に載せた非公開の隣を読み取り専用の鍵で clone できるようになった (この repository の隣はすべて公開なので、clone の仕方は変わらない)
- Licence: `AGPL-3.0` → `LicenseRef-Proprietary`
- 依存: sibling の ALICE-Crypto を `4ab0f0e` に (deny の例外は `LicenseRef-Proprietary`)
- `alice-sign` の git rev を 8a1b00d に上げた (HMAC-SHA256 の追加のみ、使っている API と byte 列は同じ)
- Ed25519 の署名・検証を `alice-sign` (MIT OR Apache-2.0、公開) から取るようにした 鍵・署名の byte 列は同じ CI は非公開の依存を取得しなくなった
- CI: 公開する文面の検査 (`Public text` workflow、`scripts/public_text.sh`) を追加 ALICE-Law の `scripts/public_text_check.py` を `.github/public-text-pin` の revision で取得し、SHA-256 が一致した時だけ使って、HEAD の全 tracked file (path と本文) と送った commit (message・追加行・追加 path) を読む 何も比較できなければ失敗する preflight でも走る

## [0.1.0] - 2026-02-23

### Added
- `ring` — Lock-free SPSC `RingBuffer` with cache-line padding (Disruptor style), `BatchConsumer`
- `message` — `Message`, `MessageHeader`, `MessageBuilder`, BLAKE3-based `MessageId`, flag constants
- `barrier` — `IdempotencyBarrier` per-sender sequence tracking, `BatchBarrier`, `GapResult` (Accept/Duplicate/Gap)
- `clock` — `VectorClock` (fixed-size inline array, O(N) merge), `HybridClock` (physical + logical)
- `journal` — Memory-mapped append-only WAL `Journal` with `JournalIter` (std feature)
- `AliceQueue` composite struct combining ring buffer + idempotency barrier
- Zero-copy persistence via mmap
- 88 unit tests + 1 doc-test

### Fixed
- `[i]` in doc comments interpreted as intra-doc links (clock.rs)
