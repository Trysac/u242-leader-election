# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed

- A leader no longer outlives its lease when the store answers late or hangs. The local deadline counts from before the request, and each request is cancelled at that deadline. Two candidates could lead at the same time before.

### Added

- Added lease-based leader election with memory, Postgres and Redis stores, monotonic terms, and elector lifecycle.
- Initial project structure from the factory utility template.
