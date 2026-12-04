"""Stable ECAC error type."""


class EcacError(Exception):
    code: str

    def __init__(self, code: str, message: str | None = None):
        self.code = code
        super().__init__(message or code)
