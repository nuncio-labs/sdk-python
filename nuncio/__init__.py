__all__ = ["NuncioClient", "NuncioBuilders", "NuncioServer", "serve", "AuthContext"]


def __getattr__(name: str):
    if name in ("NuncioClient", "NuncioBuilders"):
        from .sdk import NuncioClient, NuncioBuilders

        return NuncioClient if name == "NuncioClient" else NuncioBuilders
    if name in ("NuncioServer", "serve"):
        from .server import NuncioServer, serve

        return NuncioServer if name == "NuncioServer" else serve
    if name == "AuthContext":
        from .directory import AuthContext

        return AuthContext
    raise AttributeError(name)


def __dir__():
    return sorted(__all__)

