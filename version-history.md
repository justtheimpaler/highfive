# HighFive &mdash; Version History

## 1.3.0 (unreleased):

- **Compatibility break**: New hash file format version 2. The new format adds row and column boundaries and also implements cummulative hashing. This makes version 1 hash files (in versions 1.2.x) incompatible with version 2 (in version 1.3.x).
- Implemented consistent shell return codes to simplify automation and unattended execution.
- The verify command now validates it doesn't compare a schema against itself.
- Timestamps now include decimal places instead of truncating them to whole seconds only.
- Fixing success condition on unreliable row ordering.
- Hardening serializers for primitive JDBC setters.
- Adding resource cleanup for drivers.
- Always escape identifiers in SQL queries instead of maintaining a black list of reserved words to escape.
- Hash files are now written atomically.
- Upgrading JDBC drivers with known CVEs.

## 1.2.9:

- NUMBER serializer to 'bigdecimal' in Oracle for numeric integers with precision greater than 18 digits.
- Fixing hashing ordering for declared columns (Oracle).
- Comprehensive SQL logging.

## 1.2.8:

- The verify command now checks for non-deterministic hashing ordering in either table.
- The verify command now checks for the row count of the tables before comparing hashes.
- Fixed hashing of empty tables.
- Better messaging.

## 1.2.7:

- Analysis commands (hashd, hashc, and hashl) implemented.
- Automated detection of invalid sorting order while hashing.
- Added non-deterministic flag to the hash file.
- Command hashdupes implemented.

## 1.2.5:

- Implemented collations in sort ordering while hashing.
- Hashing now continues on SQL errors, displaying the error messages.
- Cursors are now enabled by default in PostgreSQL when selecting.

## 1.2.4:

- Implemented cursors while hashing.
- Switched to JUL instead of Log4j.
- Fixed PostgreSQL primary key discovery.

## 1.2.3:

- Implemented SQL query log feature.

## 1.2.2:

- Fixing limiting in PostgreSQL.

## 1.2.1:

- Adding better handling of reserved words.
- Adding support for non-standard identifiers that require quoting.

## 1.2.0:

- The copy command is now implemented.
- All JDBC drivers are now externalized.
- Supports for six databases: Oracle, DB2 LUW, PostgreSQL, SQL Server, MySQL, and MariaDB.

## 1.1.0:

- Initial version that implements hashing.
- Commands hash and verify are implemented.
- Diagnostic commands listtables and listcolums are implemented.

