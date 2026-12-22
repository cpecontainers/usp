# Changelog

## [0.5.1](https://github.com/cpecontainers/usp/compare/v0.5.0...v0.5.1) (2026-12-22)


### Fixed

* **service:** build for 32-bit MIPS, which has no 64-bit atomics ([#13](https://github.com/cpecontainers/usp/issues/13)) ([fb65d71](https://github.com/cpecontainers/usp/commit/fb65d71cbea54d7caf0765f96fb085da6e72b3f0))

## [0.5.0](https://github.com/cpecontainers/usp/compare/v0.4.0...v0.5.0) (2026-12-22)


### Added

* **client:** set, add and delete many objects in one message ([#9](https://github.com/cpecontainers/usp/issues/9)) ([adabc69](https://github.com/cpecontainers/usp/commit/adabc69544c38c9f5bcbfdc41de42ab789e7fe48))
* **stop:** exit or notice when the runtime stops the app ([#11](https://github.com/cpecontainers/usp/issues/11)) ([505ad5b](https://github.com/cpecontainers/usp/commit/505ad5bc9b1bbecfc9b72aeccddd20fa8d27c690))
* **tree:** keep what Controllers wrote across restarts ([#10](https://github.com/cpecontainers/usp/issues/10)) ([a1c81b5](https://github.com/cpecontainers/usp/commit/a1c81b576fc035448fb5be267b4e8fdf50d1fdb5))

## [0.4.0](https://github.com/cpecontainers/usp/compare/v0.3.0...v0.4.0) (2026-12-14)


### Added

* **service:** a tree of objects with tables Controllers add rows to ([#7](https://github.com/cpecontainers/usp/issues/7)) ([64f5f33](https://github.com/cpecontainers/usp/commit/64f5f335c0197d494aed086718d1610c3b50246f))

## [0.3.0](https://github.com/cpecontainers/usp/compare/v0.2.0...v0.3.0) (2026-12-13)


### Added

* **client:** run a command with operate ([#5](https://github.com/cpecontainers/usp/issues/5)) ([28328ee](https://github.com/cpecontainers/usp/commit/28328ee0b22228f4a3009906c6ee9cf57c7b51bd))

## [0.2.0](https://github.com/cpecontainers/usp/compare/v0.1.0...v0.2.0) (2026-12-12)


### Added

* read-only tables under a Service's object ([#3](https://github.com/cpecontainers/usp/issues/3)) ([83b1e1b](https://github.com/cpecontainers/usp/commit/83b1e1b0241005d5b47a21c129d610f88fd17150))

## 0.1.0 (2026-12-11)


### Added

* USP over a gateway's Unix domain sockets, as a Service and as a client ([48b8783](https://github.com/broadbandhub/usp/commit/48b8783c610401d929bcb89e0ca948414b7f3de8))
