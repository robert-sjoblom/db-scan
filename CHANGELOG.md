# Changelog

## [1.0.0](https://github.com/robert-sjoblom/db-scan/compare/v0.7.1...v1.0.0) (2026-12-10)


### ⚠ BREAKING CHANGES

* **csv:** the CSV has a new first column, scan_time.

### Bug Fixes

* **analyze:** account for nodes whose health check failed ([#84](https://github.com/robert-sjoblom/db-scan/issues/84)) ([6c5dc4e](https://github.com/robert-sjoblom/db-scan/commit/6c5dc4edc2cfca4a7085f3b24d6dd229fb898eac))
* **cluster:** analyze clusters of any size ([#87](https://github.com/robert-sjoblom/db-scan/issues/87)) ([f4387ca](https://github.com/robert-sjoblom/db-scan/commit/f4387ca09235cd5c6efae4826ea0224cbd250155))
* **csv:** encode every field and append across watch scans ([#94](https://github.com/robert-sjoblom/db-scan/issues/94)) ([aa9dd05](https://github.com/robert-sjoblom/db-scan/commit/aa9dd05989e0383fd0b93a5793f166db3c9ee82d))
* report scan failures and cluster health through the exit code ([#90](https://github.com/robert-sjoblom/db-scan/issues/90)) ([baf69b6](https://github.com/robert-sjoblom/db-scan/commit/baf69b642e70404929b72fb866bd581a656035cc))
* **scan:** bound each node examination with a deadline ([#88](https://github.com/robert-sjoblom/db-scan/issues/88)) ([af97f79](https://github.com/robert-sjoblom/db-scan/commit/af97f7934f0a512604d422d9a6278d5ade8d01c8))
* **scan:** report exactly one record per node ([#86](https://github.com/robert-sjoblom/db-scan/issues/86)) ([2a3be9b](https://github.com/robert-sjoblom/db-scan/commit/2a3be9b675a18b6b954e06be6b556b80a641b756))
* **split-brain:** refuse a timeline pick the evidence does not support ([#91](https://github.com/robert-sjoblom/db-scan/issues/91)) ([9ebdc06](https://github.com/robert-sjoblom/db-scan/commit/9ebdc0626825612d68d388cdaff783c021761c4d))
* **split-brain:** refuse to pick among more than two primaries ([#92](https://github.com/robert-sjoblom/db-scan/issues/92)) ([845d1e0](https://github.com/robert-sjoblom/db-scan/commit/845d1e01e8cbe305adb542b7bc0cd129a91820d8))
* **writer:** show no pick when split brain designates no primary ([#93](https://github.com/robert-sjoblom/db-scan/issues/93)) ([4fe75f0](https://github.com/robert-sjoblom/db-scan/commit/4fe75f0810ce6d75340892d7b01a32a8bd9434f5))
* **writer:** use map_or_default for the csv lag column ([#82](https://github.com/robert-sjoblom/db-scan/issues/82)) ([65d30ca](https://github.com/robert-sjoblom/db-scan/commit/65d30caaadc3f88667b7588e3662aa4832098e3f))

## [0.7.1](https://github.com/robert-sjoblom/db-scan/compare/v0.7.0...v0.7.1) (2026-10-31)


### Bug Fixes

* **capture:** try a list of hosts and write to primary ([#80](https://github.com/robert-sjoblom/db-scan/issues/80)) ([9e1fb1c](https://github.com/robert-sjoblom/db-scan/commit/9e1fb1c7601a7b1c83528622036ffb0a7aa5c76d))

## [0.7.0](https://github.com/robert-sjoblom/db-scan/compare/v0.6.0...v0.7.0) (2026-10-31)


### Features

* **output:** state ReducedRedundancy reason when possible ([#78](https://github.com/robert-sjoblom/db-scan/issues/78)) ([b380254](https://github.com/robert-sjoblom/db-scan/commit/b380254d008c3cd67e145dde332a788b336bb9c8))

## [0.6.0](https://github.com/robert-sjoblom/db-scan/compare/v0.5.1...v0.6.0) (2026-10-31)


### Features

* **config:** read dev cert clusters from postgres.cert_clusters ([#76](https://github.com/robert-sjoblom/db-scan/issues/76)) ([719c996](https://github.com/robert-sjoblom/db-scan/commit/719c996b6602cdcfc6aeb80faf9dfd0dde78b54a))

## [0.5.1](https://github.com/robert-sjoblom/db-scan/compare/v0.5.0...v0.5.1) (2026-10-08)


### Bug Fixes

* **release:** publish aarch64-apple-darwin builds ([#74](https://github.com/robert-sjoblom/db-scan/issues/74)) ([59da01f](https://github.com/robert-sjoblom/db-scan/commit/59da01fe0d92296fc9b2d54c7fabe63cf623e2cc))

## [0.5.0](https://github.com/robert-sjoblom/db-scan/compare/v0.4.1...v0.5.0) (2026-10-08)


### Features

* **analyze:** surface the timeline fork LSN in split-brain details ([#72](https://github.com/robert-sjoblom/db-scan/issues/72)) ([c03e70a](https://github.com/robert-sjoblom/db-scan/commit/c03e70a2b941050ba64ede6e848d23e1aebc6118))

## [0.4.1](https://github.com/robert-sjoblom/db-scan/compare/v0.4.0...v0.4.1) (2026-10-07)


### Bug Fixes

* **updater:** keep the binary runnable after a sudo self-update ([#70](https://github.com/robert-sjoblom/db-scan/issues/70)) ([8e80bbf](https://github.com/robert-sjoblom/db-scan/commit/8e80bbf0771f7144bf9d6a9e6293c6de9672d755))

## [0.4.0](https://github.com/robert-sjoblom/db-scan/compare/v0.3.0...v0.4.0) (2026-10-01)


### Features

* **adr:** align implementation with ADR-002 as far as possible ([d5f9d77](https://github.com/robert-sjoblom/db-scan/commit/d5f9d7797163439aa19bb73b8e79478dfebff580))
* **analyze:** flag primaries that cannot satisfy sync quorum ([c4cabbb](https://github.com/robert-sjoblom/db-scan/commit/c4cabbbf9daced2605156995fd2311b8de350f08))
* **analyze:** refuse to resolve split-brain when sysids disagree ([#59](https://github.com/robert-sjoblom/db-scan/issues/59)) ([5050ba2](https://github.com/robert-sjoblom/db-scan/commit/5050ba2a8bfbfa4363771807a3335af5084ee84c))
* **analyze:** refuse to resolve when synchronous commit is weakened ([22fc98d](https://github.com/robert-sjoblom/db-scan/commit/22fc98d7efacaabe4c9b38e0a48e2addb2979499))
* **analyze:** require live, bidirectional streaming in split-brain gate ([#60](https://github.com/robert-sjoblom/db-scan/issues/60)) ([e71ec49](https://github.com/robert-sjoblom/db-scan/commit/e71ec4903938909960d90a3c6f42a02540a3e7ab))
* **config:** tolerate unknown config keys with a warning ([#67](https://github.com/robert-sjoblom/db-scan/issues/67)) ([412e463](https://github.com/robert-sjoblom/db-scan/commit/412e4635ac9b7b9157523dab7543c14f455da2b0))
* Remote capture: persist per-run pipeline state to internal postgres ([#57](https://github.com/robert-sjoblom/db-scan/issues/57)) ([b6d3c4b](https://github.com/robert-sjoblom/db-scan/commit/b6d3c4b9db433b793cc2db618da7c630f1c46c3c))
* **scan:** capture applied/received LSN for divergence diagnosis ([#65](https://github.com/robert-sjoblom/db-scan/issues/65)) ([775f90e](https://github.com/robert-sjoblom/db-scan/commit/775f90ee2a89233388b91c597a73b0069369eeba))


### Bug Fixes

* **analyze:** stop quorum-unsatisfied findings from refusing own resolution ([87e51e5](https://github.com/robert-sjoblom/db-scan/commit/87e51e58496e4ae3280fc7efcf7326aacbb7595f))

## [0.3.0](https://github.com/robert-sjoblom/db-scan/compare/v0.2.3...v0.3.0) (2026-05-25)


### Features

* add archive lagging as a reason ([37ace1f](https://github.com/robert-sjoblom/db-scan/commit/37ace1f033a7cc649b34b9538053928b6472a077))
* add Confidence and findings to SplitBrainInfo ([#55](https://github.com/robert-sjoblom/db-scan/issues/55)) ([64979a3](https://github.com/robert-sjoblom/db-scan/commit/64979a34b2c83e3458f816bfc3ca2c510394fcee))
* collect timeline-history file and add fork-LSN parser ([7ef6737](https://github.com/robert-sjoblom/db-scan/commit/7ef6737511ea0a1adad12ff47d74d42668841ac5))
* ensure each health check captures a current_time ([a37cae2](https://github.com/robert-sjoblom/db-scan/commit/a37cae209c4917035e28710540864f231d916409))


### Bug Fixes

* add current_time to primary health check + use , not : in json object syntax ([#56](https://github.com/robert-sjoblom/db-scan/issues/56)) ([c091630](https://github.com/robert-sjoblom/db-scan/commit/c09163065d10f6e8797380375b53f2a1bcd33682))

## [0.2.3](https://github.com/robert-sjoblom/db-scan/compare/v0.2.2...v0.2.3) (2026-05-18)


### Bug Fixes

* check full ring buffer for disk checks ([ede6aa8](https://github.com/robert-sjoblom/db-scan/commit/ede6aa85719974cd335ad34feef577246a3195a9))
* expose last failed at for WAL archive failures ([5b39f53](https://github.com/robert-sjoblom/db-scan/commit/5b39f532a403dec44e8d0de6d201e65a53f0c23a))

## [0.2.2](https://github.com/robert-sjoblom/db-scan/compare/v0.2.1...v0.2.2) (2026-05-17)


### Bug Fixes

* use correct bin path in archive for self-update ([e269d92](https://github.com/robert-sjoblom/db-scan/commit/e269d92d697f5649086aa7a28de49f82647043b2))

## [0.2.1](https://github.com/robert-sjoblom/db-scan/compare/v0.2.0...v0.2.1) (2026-05-17)


### Bug Fixes

* use rustls for self-update ([2ec9770](https://github.com/robert-sjoblom/db-scan/commit/2ec977098a0a2aa7f238a9dcadfd03f127026c63))

## [0.2.0](https://github.com/robert-sjoblom/db-scan/compare/v0.1.1...v0.2.0) (2026-05-17)


### Features

* implement self-update ([f7930d2](https://github.com/robert-sjoblom/db-scan/commit/f7930d2ee38875657dc3d5f9d966b4befddf113a))

## [0.1.1](https://github.com/robert-sjoblom/db-scan/compare/0.1.0...v0.1.1) (2026-05-17)


### Bug Fixes

* update error-stack ([74d9740](https://github.com/robert-sjoblom/db-scan/commit/74d9740f6c375063caf852969d4eaa4e41c03dd6))
