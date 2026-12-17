# Published SurrealDB 4.1.1 sources

Public upstream Git has no 4.1.x release tag or fetchable release commit.
This import overlays the published crates on the tree of v4.0.2
(`cd9b86d0c2f0e970b328833f0479a07895c1bfdd`). Counting added, removed and
byte-changed files under the published crates, that tree differs by 1,484
files, compared with 1,495 for upstream/main (`1b73f91bc1`). Unpublished
member directories are outside the comparison.

The import commit's Git parent is v4.0.1
(`1126de4046e33b8e677fb587d700c827c0050b4a`), the base of `lynx/4.0.1`, and
`.github/` is kept exactly as v4.0.1 has it: the fork does not hold the 15
upstream commits between v4.0.1 and v4.0.2, which change 28 files under
`.github/`, and the Lynx sessions do not write workflow files. Everything
else outside the published crates is v4.0.2's.

Each listed directory contains the package files with `Cargo.toml.orig`
renamed to `Cargo.toml`. The registry manifest, package lockfile and Cargo
markers are omitted. Each original archive came from
`https://static.crates.io/crates/<crate>/<crate>-4.1.1.crate`. SHA-256
values come from `https://crates.io/api/v1/crates/<crate>/4.1.1`.

## Expected differences

Cargo omits path-only dev-dependencies without a version requirement
when publishing. The original manifests keep these four declarations.
The first two inherit the path from the workspace.

| Manifest and line | Dev-dependency | Path from declaration | Features requested |
|---|---|---|---|
| surrealdb/mysql/Cargo.toml:23 | surrealdb-sqlfront-spec | surrealdb/sqlfront-spec | default |
| surrealdb/pgsql/Cargo.toml:24 | surrealdb-sqlfront-spec | surrealdb/sqlfront-spec | default |
| surrealdb/mywire/Cargo.toml:59 | surrealdb-mywire | . | default, listener |
| surrealdb/pgwire/Cargo.toml:63 | surrealdb-pgwire | . | default, listener |

## Verification

From the session root with the import commit checked out in `deps/surrealdb`, the cached
API responses, archives and extractions in `research/scratch/b28`, run

```sh
bash research/logs/b28/verify-import.sh
```

The checker verifies the table, compares file bytes and asks Cargo for
metadata from the workspace and each archive's normalized manifest. A
nonzero exit means this tree is unverified. No builds are required.

| Crate | SHA-256 | VCS commit | Path |
|---|---|---|---|
| surrealdb | 5e3530a9f0a25d74e0891179821d67a4ed9c782437b390eff6c9e1cc429c80c8 | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb |
| surrealdb-catalog | 725a326e2b780451860bc781b87c10d8d44731dd7355b49db7cb687d73bab11a | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/catalog |
| surrealdb-cbor | 4e305f654ad4b9d2f38a457d731b2a826daf8000fffdd451a60c10a40088c29f | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/cbor |
| surrealdb-cnf | 7c4ec632a1b6d7e3096a172b37d7b82ddd6596c64fac1c446ea76784edf3aa0c | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/cnf |
| surrealdb-collections | 879864840a171ca238cb094f87035006d7d09bb38f8b5f59294506115f3adc29 | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/collections |
| surrealdb-common | 8247e09c580a61b124b5e6f0e0c635ffd804efe4c2edda1d8d3154ff3155be6a | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/common |
| surrealdb-core | a37fb29d194aa0abb3d16f6863f5079affa7c7b79e8f9bc2c25757a51b055b6e | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/core |
| surrealdb-datastore | 7dc83b1caf741085614b972880e9bd6c70896042db6bfe7c1a2383156842da63 | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/datastore |
| surrealdb-engine-api | 10677fa731fb27bac4c235305c2ed4f5a3bb5d578b8f0e1546447b0b45a45b4a | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/engine-api |
| surrealdb-engine-local | 034336c384769a4b83a63d16a308cdba6389d66ae41bd3213a48af678397d0b6 | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/engine-local |
| surrealdb-expr | 5a34b0094e2e24fbc492e8a2d7a6a8e90f1c8fdacb836d13dea69c4dc3f5734c | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/expr |
| surrealdb-gql | 6001ea4dbdbaeee4f8586064aa1057b2042294e862fff636754085ef3d9d74df | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/gql |
| surrealdb-iam | 0efbeb424a60b3f611a19083987871dab2cf9c708b4ff0db8958c43c28a0d8d6 | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/iam |
| surrealdb-idx | 73e4f799099cf4b26548428f1ec0246f711dd6c805db84a80bcaa4b0fffecb20 | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/idx |
| surrealdb-keyspace-macro | 217eb7d8ac3343e9d5f5264bf376633fdd6be259e0eb3f495ba62c97bd3b5c3b | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/keyspace-macro |
| surrealdb-kvs | 0958e590c2e4485db3dfdee99ab7795770ca6c803b648aa7237d4e40bd93c711 | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/kvs |
| surrealdb-kvs-any | ef882644cd285ac5d2cf5d7b69c7a40b1d54bb57bd01508e6c29e6c8849197ef | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/kvs-any |
| surrealdb-kvs-mem | a2a40b49b3a5bcedac7f0093efb13190c934b3beb240a4a0550e8152adeb875f | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/kvs-mem |
| surrealdb-kvs-surrealkv | 90f0b0422b990eab116e9b9178760f6b11bcbcd2dfdbb21c969ee5895ab213d5 | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/kvs-surrealkv |
| surrealdb-kvs-test | 1763bc26375ff9d46f3c46c36203503dfc36fde08e6364391519e1d12946f436 | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/kvs-test |
| surrealdb-mcp | 5fd62801c84d850437734b33bdd3768d775b53d1d2245362de70d29c9cbf1cff | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/mcp |
| surrealdb-mysql | b865ad6f65d0da0895a473576d90842006460aca855a1c88d827986364737a33 | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/mysql |
| surrealdb-mywire | cf2019ec2404d61f174e60b9411f8981de836dad83ee32f9f62b0e173104a9ca | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/mywire |
| surrealdb-observe | 34f54341c6ae64616513714ee7dcd79fa41fe5204181aea7634b2cc4a1f4a60a | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/observe |
| surrealdb-parse-common | 89adb7a33f0543583727d96062c1dcb2f4e29309a9899feb5e519ec239949cb8 | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/parse-common |
| surrealdb-parser-next | d1cb356cb841918e2c88a15554a624400b4103aa84298ab57f92ac0c75d04ac1 | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/parser-next |
| surrealdb-pgsql | cc282dacc880d2e06b947eda85efe8955db23eaea22e547b9aa0e6c8bde3738b | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/pgsql |
| surrealdb-pgwire | 9b821b7d3b8edf5ce5cdab6f692b7220abd09be9078320032f36bea1d02f94bf | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/pgwire |
| surrealdb-rpc | 9b80fd793035eb8c2e18b6b8319191c96773317b173cfd9a64a725e6cda095f9 | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/rpc |
| surrealdb-runtime | d21d7e11f4bf4bd3ee1e8b68b0e87d0b3e6b8a017b135a960f13c05c76a31ff4 | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/runtime |
| surrealdb-server | 1296626908ac0ffe6de3d30e9b514fdb3f23bda054f5b9b7fcfcd99e96074190 | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/server |
| surrealdb-sqlfront-derive | 369b00cc91859a8f08833674abfa58de45c7502d9a808d0f2732a20b39a306d7 | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/sqlfront-derive |
| surrealdb-sqlplan | bf4d0de7a81e7dfe9f3c2b041314388b92e02e68c8d13118f13fa406db98c2f8 | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/sqlplan |
| surrealdb-sqon | ddebea5385523afed04a67421269231cd62d83322cf7a116e870fd784fcc3539 | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/sqon |
| surrealdb-stored-derive | 445f67106a5be0dd2d0be05c4eb3bdf47352d12af0aafc385a64caaca0ed0c08 | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/stored-derive |
| surrealdb-strand | 08975a5685338648c7708fbaea634338d4f9b89c63dafa7091ab378987ae04d1 | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/strand |
| surrealdb-types | 88a7f910b98b2004f3f5db34fc289410698f3cdbcf95f89aa42df2cd52d01c10 | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/types |
| surrealdb-types-derive | 4bed5b7918aa5ecca01a77852fcce386881d6ad50208bc5305a3b87c60c4d1af | bbc2aefafdfd23184289222724197e5831b430d9 | surrealdb/types/derive |
