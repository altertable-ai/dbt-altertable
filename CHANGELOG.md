# Changelog

## [0.4.0](https://github.com/altertable-ai/dbt-altertable/compare/dbt-altertable-v0.3.0...dbt-altertable-v0.4.0) (2026-12-11)


### Features

* record direct inputs and upstream lineage in DuckLake tags ([40e234f](https://github.com/altertable-ai/dbt-altertable/commit/40e234f83961656c3026d7ba4bf52e1b80eaa4a5))


### Bug Fixes

* use upstream for build-time lineage ([#78](https://github.com/altertable-ai/dbt-altertable/issues/78)) ([8272840](https://github.com/altertable-ai/dbt-altertable/commit/8272840f06bb357e3ae02e8fbdab29afe281b61f))

## [0.3.0](https://github.com/altertable-ai/dbt-altertable/compare/dbt-altertable-v0.2.18...dbt-altertable-v0.3.0) (2026-12-07)


### Features

* set DuckLake tags on relations and columns from altertable_tags ([#70](https://github.com/altertable-ai/dbt-altertable/issues/70)) ([29e0623](https://github.com/altertable-ai/dbt-altertable/commit/29e0623aa44dd9852ba16500fdd50bb6dfafd798))
* sign in with the browser (authenticator: externalbrowser) ([#71](https://github.com/altertable-ai/dbt-altertable/issues/71)) ([d4db56c](https://github.com/altertable-ai/dbt-altertable/commit/d4db56cbc4b8ed2ada81351bad82b0b0390efe3b))


### Bug Fixes

* **deps:** refresh vulnerable adapter lockfile dependencies ([#72](https://github.com/altertable-ai/dbt-altertable/issues/72)) ([eb67e8d](https://github.com/altertable-ai/dbt-altertable/commit/eb67e8de26e6aa9ed10008ec81f2e48426ce59b7))

## [0.2.18](https://github.com/altertable-ai/dbt-altertable/compare/dbt-altertable-v0.2.17...dbt-altertable-v0.2.18) (2026-12-03)


### Bug Fixes

* support snapshots and docs for models outside the default catalog ([#67](https://github.com/altertable-ai/dbt-altertable/issues/67)) ([1f6d794](https://github.com/altertable-ai/dbt-altertable/commit/1f6d794619c64c97655434e0b7932e5269bade5b))

## [0.2.17](https://github.com/altertable-ai/dbt-altertable/compare/dbt-altertable-v0.2.16...dbt-altertable-v0.2.17) (2026-11-26)


### Features

* **persist_docs:** persist column comments on views ([#66](https://github.com/altertable-ai/dbt-altertable/issues/66)) ([4dcaf7e](https://github.com/altertable-ai/dbt-altertable/commit/4dcaf7e572c1aa0349d930824e8fa37a99f6a66a))


### Performance Improvements

* skip no-op column type expansion on incremental and snapshot runs ([#64](https://github.com/altertable-ai/dbt-altertable/issues/64)) ([98a14e4](https://github.com/altertable-ai/dbt-altertable/commit/98a14e45fac6285f799e6a1f3d9d34aa3eb46d95))

## [0.2.16](https://github.com/altertable-ai/dbt-altertable/compare/dbt-altertable-v0.2.15...dbt-altertable-v0.2.16) (2026-11-06)


### Bug Fixes

* support dbt-duckdb 1.11.1 ([#62](https://github.com/altertable-ai/dbt-altertable/issues/62)) ([d467d8a](https://github.com/altertable-ai/dbt-altertable/commit/d467d8aa631b24cdb6cda1548b94c65e6536c2de))

## [0.2.15](https://github.com/altertable-ai/dbt-altertable/compare/dbt-altertable-v0.2.14...dbt-altertable-v0.2.15) (2026-11-04)


### Performance Improvements

* drop incremental temp relations and stage them as views when the rows are read once ([#60](https://github.com/altertable-ai/dbt-altertable/issues/60)) ([5ece51f](https://github.com/altertable-ai/dbt-altertable/commit/5ece51f02b221ee8f992c3af7f29090b0df023ff))

## [0.2.14](https://github.com/altertable-ai/dbt-altertable/compare/dbt-altertable-v0.2.13...dbt-altertable-v0.2.14) (2026-10-28)


### Features

* support Python models ([#58](https://github.com/altertable-ai/dbt-altertable/issues/58)) ([82e6cd2](https://github.com/altertable-ai/dbt-altertable/commit/82e6cd2611e9c007771ba1df6942e3064dcd2a10))

## [0.2.13](https://github.com/altertable-ai/dbt-altertable/compare/dbt-altertable-v0.2.12...dbt-altertable-v0.2.13) (2026-10-16)


### Bug Fixes

* **deps:** pick up altertable-flightsql 0.4.1 keepalive ([#56](https://github.com/altertable-ai/dbt-altertable/issues/56)) ([b6c3385](https://github.com/altertable-ai/dbt-altertable/commit/b6c338524701a367767ce91b087ade179e8e23b6))

## [0.2.12](https://github.com/altertable-ai/dbt-altertable/compare/dbt-altertable-v0.2.11...dbt-altertable-v0.2.12) (2026-10-16)


### Bug Fixes

* **connections:** preserve duplicate result column values ([#50](https://github.com/altertable-ai/dbt-altertable/issues/50)) ([2b81611](https://github.com/altertable-ai/dbt-altertable/commit/2b8161120a2c2c7bf140308ad4aabb3bf489c95a))
* **connections:** reopen expired Flight sessions ([#54](https://github.com/altertable-ai/dbt-altertable/issues/54)) ([d284b84](https://github.com/altertable-ai/dbt-altertable/commit/d284b84c30be94ca7c9a38c4223dc361f8c41b33))

## [0.2.11](https://github.com/altertable-ai/dbt-altertable/compare/dbt-altertable-v0.2.10...dbt-altertable-v0.2.11) (2026-10-15)


### Bug Fixes

* **connections:** log SQL exception details ([#51](https://github.com/altertable-ai/dbt-altertable/issues/51)) ([d775743](https://github.com/altertable-ai/dbt-altertable/commit/d775743e39f4806f311a371d2a1d5c3aa250fb6b))

## [0.2.10](https://github.com/altertable-ai/dbt-altertable/compare/dbt-altertable-v0.2.9...dbt-altertable-v0.2.10) (2026-10-15)


### Features

* support configurable compute_size in profile ([#46](https://github.com/altertable-ai/dbt-altertable/issues/46)) ([57eda0a](https://github.com/altertable-ai/dbt-altertable/commit/57eda0a65a59f3c12f6dc8f05786c84422c01b5d))


### Bug Fixes

* **connections:** omit sensitive diagnostics ([#48](https://github.com/altertable-ai/dbt-altertable/issues/48)) ([e7383a8](https://github.com/altertable-ai/dbt-altertable/commit/e7383a8f65ab799f2655c70ece5f500a213a5136))


### Code Refactoring

* **seeds:** reuse dbt default seed loader ([#47](https://github.com/altertable-ai/dbt-altertable/issues/47)) ([cd3eed8](https://github.com/altertable-ai/dbt-altertable/commit/cd3eed8e5de095d2fce6049a0b24a921cb893b36))

## [0.2.9](https://github.com/altertable-ai/dbt-altertable/compare/dbt-altertable-v0.2.8...dbt-altertable-v0.2.9) (2026-09-29)


### Features

* **duckdb:** declare DuckDB as the parent adapter ([#43](https://github.com/altertable-ai/dbt-altertable/issues/43)) ([db8871d](https://github.com/altertable-ai/dbt-altertable/commit/db8871d3db322866fde17049c0b692100439e346))

## [0.2.8](https://github.com/altertable-ai/dbt-altertable/compare/dbt-altertable-v0.2.7...dbt-altertable-v0.2.8) (2026-09-25)


### Bug Fixes

* **relation:** let dbt build --empty keep user aliases on ref() ([#41](https://github.com/altertable-ai/dbt-altertable/issues/41)) ([3cf30d0](https://github.com/altertable-ai/dbt-altertable/commit/3cf30d020e7fa93676fcce1258ad3d7adfbfb300))

## [0.2.7](https://github.com/altertable-ai/dbt-altertable/compare/dbt-altertable-v0.2.6...dbt-altertable-v0.2.7) (2026-09-07)


### Bug Fixes

* **hooks:** ensure standalone COMMIT; now uses Flight’s transaction API ([#38](https://github.com/altertable-ai/dbt-altertable/issues/38)) ([07f123a](https://github.com/altertable-ai/dbt-altertable/commit/07f123a0c5550ea3ab21450c3d2162a9b22e6776))

## [0.2.6](https://github.com/altertable-ai/dbt-altertable/compare/dbt-altertable-v0.2.5...dbt-altertable-v0.2.6) (2026-07-30)


### Bug Fixes

* **incremental:** support delete-insert runs ([#35](https://github.com/altertable-ai/dbt-altertable/issues/35)) ([a093529](https://github.com/altertable-ai/dbt-altertable/commit/a09352924a014a72ec74f41fab75fc036740ee0e))

## [0.2.5](https://github.com/altertable-ai/dbt-altertable/compare/dbt-altertable-v0.2.4...dbt-altertable-v0.2.5) (2026-07-25)


### Performance Improvements

* **connections:** isolate Flight sessions per dbt connection ([#33](https://github.com/altertable-ai/dbt-altertable/issues/33)) ([37787a6](https://github.com/altertable-ai/dbt-altertable/commit/37787a6271698911eecda935e5278ecc44074400))

## [0.2.4](https://github.com/altertable-ai/dbt-altertable/compare/dbt-altertable-v0.2.3...dbt-altertable-v0.2.4) (2026-05-16)


### Features

* add MetricFlow compatibility patch for dbt-altertable ([#26](https://github.com/altertable-ai/dbt-altertable/issues/26)) ([8cad37f](https://github.com/altertable-ai/dbt-altertable/commit/8cad37f7312b66456707d9a328e072f328930b28))


### Bug Fixes

* reuse shared client across threads ([#30](https://github.com/altertable-ai/dbt-altertable/issues/30)) ([9bb3d76](https://github.com/altertable-ai/dbt-altertable/commit/9bb3d763ea77b25151570c43f465c09e9b59af09))
* **seeds:** default to INSERT batches and gate COPY fast path ([#29](https://github.com/altertable-ai/dbt-altertable/issues/29)) ([7f87082](https://github.com/altertable-ai/dbt-altertable/commit/7f87082471ac8a999db611ac23db80d96351afb6))

## [0.2.3](https://github.com/altertable-ai/dbt-altertable/compare/dbt-altertable-v0.2.2...dbt-altertable-v0.2.3) (2026-04-28)


### Bug Fixes

* **persist_docs:** fail gracefully when trying to add a comment on view columns ([#22](https://github.com/altertable-ai/dbt-altertable/issues/22)) ([e0b3c5c](https://github.com/altertable-ai/dbt-altertable/commit/e0b3c5cc01d549670cc34965f00f9ed0f116ba8a))

## [0.2.2](https://github.com/altertable-ai/dbt-altertable/compare/dbt-altertable-v0.2.1...dbt-altertable-v0.2.2) (2026-04-27)


### Features

* expose all user-allowed catalogs in each dbt session ([#14](https://github.com/altertable-ai/dbt-altertable/issues/14)) ([4c7b701](https://github.com/altertable-ai/dbt-altertable/commit/4c7b701e37a7dc50c69c9f00a8232ef3517d75eb))
* make everything ready for release ([#2](https://github.com/altertable-ai/dbt-altertable/issues/2)) ([0d09027](https://github.com/altertable-ai/dbt-altertable/commit/0d090274ff4d6c1ab9544cdacc75a611d2d73f63))


### Bug Fixes

* connect without binding a schema ([#11](https://github.com/altertable-ai/dbt-altertable/issues/11)) ([9cbc523](https://github.com/altertable-ai/dbt-altertable/commit/9cbc523c2520f1b00a0c2f403216c633875ca70d))
* **macros:** omit CASCADE from drop statements for DuckLake ([#15](https://github.com/altertable-ai/dbt-altertable/issues/15)) ([bcf065d](https://github.com/altertable-ai/dbt-altertable/commit/bcf065d6d4b5a7e5ba62c7660a127160289711d6))
* persisted docs and integration tests ([#17](https://github.com/altertable-ai/dbt-altertable/issues/17)) ([54415c3](https://github.com/altertable-ai/dbt-altertable/commit/54415c337cb9a8040ed0f6719428b36dbffc27df))


### Performance Improvements

* **connections:** fetch Arrow natively and lazy-materialize rows ([#7](https://github.com/altertable-ai/dbt-altertable/issues/7)) ([ff615ca](https://github.com/altertable-ai/dbt-altertable/commit/ff615ca3b12e962d4d4b8f45599144632a292abc))

## [0.2.1](https://github.com/altertable-ai/dbt-altertable/compare/v0.2.0...v0.2.1) (2026-04-27)


### Bug Fixes

* persisted docs and integration tests ([#17](https://github.com/altertable-ai/dbt-altertable/issues/17)) ([54415c3](https://github.com/altertable-ai/dbt-altertable/commit/54415c337cb9a8040ed0f6719428b36dbffc27df))

## [0.2.0](https://github.com/altertable-ai/dbt-altertable/compare/v0.1.0...v0.2.0) (2026-04-23)


### Features

* expose all user-allowed catalogs in each dbt session ([#14](https://github.com/altertable-ai/dbt-altertable/issues/14)) ([4c7b701](https://github.com/altertable-ai/dbt-altertable/commit/4c7b701e37a7dc50c69c9f00a8232ef3517d75eb))


### Bug Fixes

* connect without binding a schema ([#11](https://github.com/altertable-ai/dbt-altertable/issues/11)) ([9cbc523](https://github.com/altertable-ai/dbt-altertable/commit/9cbc523c2520f1b00a0c2f403216c633875ca70d))
* **macros:** omit CASCADE from drop statements for DuckLake ([#15](https://github.com/altertable-ai/dbt-altertable/issues/15)) ([bcf065d](https://github.com/altertable-ai/dbt-altertable/commit/bcf065d6d4b5a7e5ba62c7660a127160289711d6))


### Performance Improvements

* **connections:** fetch Arrow natively and lazy-materialize rows ([#7](https://github.com/altertable-ai/dbt-altertable/issues/7)) ([ff615ca](https://github.com/altertable-ai/dbt-altertable/commit/ff615ca3b12e962d4d4b8f45599144632a292abc))

## 0.1.0 (2025-11-30)


### Features

* make everything ready for release ([#2](https://github.com/altertable-ai/dbt-altertable/issues/2)) ([0d09027](https://github.com/altertable-ai/dbt-altertable/commit/0d090274ff4d6c1ab9544cdacc75a611d2d73f63))
