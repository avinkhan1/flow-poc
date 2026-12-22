from datetime import UTC, datetime, timedelta
from uuid import UUID

import jwt

ALGORITHM = "HS256"


class InvalidTokenError(Exception):
    pass


def issue_token(tenant_id: UUID, secret: str, ttl: timedelta) -> str:
    now = datetime.now(UTC)
    claims = {"tenant_id": str(tenant_id), "iat": now, "exp": now + ttl}
    return jwt.encode(claims, secret, algorithm=ALGORITHM)


def tenant_from_token(token: str, secret: str) -> UUID:
    try:
        claims = jwt.decode(
            token, secret, algorithms=[ALGORITHM], options={"require": ["exp", "tenant_id"]}
        )
        return UUID(claims["tenant_id"])
    except (jwt.InvalidTokenError, ValueError, TypeError) as error:
        raise InvalidTokenError(str(error)) from error
