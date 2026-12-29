# Changelog

## 2026-12-28

### Fixed
- One quote whose detail requests always fail no longer blocks quotes and line_items for good. After three failed syncs in a row, the next one finishes without its details or line items, and a warning names it. Every sync tries it again.

## 2026-12-08

### Added
- Initial release of the DealHub capture connector.
