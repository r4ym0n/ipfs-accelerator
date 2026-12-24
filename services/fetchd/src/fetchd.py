#!/usr/bin/env python3
"""meme-image-fetchd compatibility facade.

The implementation is split by responsibility:
core signal types/codecs, transport primitives, admission state, ingest adapters,
token/preheat orchestration, and process control wiring.
"""
if __package__:
    from .fetchd_core import *  # noqa: F401,F403
    from .fetchd_transport import *  # noqa: F401,F403
    from .fetchd_store import *  # noqa: F401,F403
    from .fetchd_ingest import *  # noqa: F401,F403
    from .fetchd_processor import *  # noqa: F401,F403
    from .fetchd_control import *  # noqa: F401,F403
else:
    from fetchd_core import *  # noqa: F401,F403
    from fetchd_transport import *  # noqa: F401,F403
    from fetchd_store import *  # noqa: F401,F403
    from fetchd_ingest import *  # noqa: F401,F403
    from fetchd_processor import *  # noqa: F401,F403
    from fetchd_control import *  # noqa: F401,F403


if __name__ == "__main__":
    main()
