"""Omit untrusted CSV path/query values from standard Uvicorn access logs."""
import logging


class CsvAccessLogFilter(logging.Filter):
    def filter(self, record):
        args = record.args
        if isinstance(args, tuple) and len(args) == 5 and isinstance(args[2], str):
            if args[2].startswith('/intake/csv-imports'):
                record.args = (*args[:2], '/intake/csv-imports', *args[3:])
        return True


def install_csv_access_filter():
    logger = logging.getLogger('uvicorn.access')
    if not any(isinstance(item, CsvAccessLogFilter) for item in logger.filters):
        logger.addFilter(CsvAccessLogFilter())
