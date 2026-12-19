"""Local, read-only console. Browse object metadata."""

import logging
from pathlib import Path

import uvicorn
from starlette.applications import Starlette
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.middleware.trustedhost import TrustedHostMiddleware
from starlette.responses import FileResponse, JSONResponse
from starlette.routing import Route

from procurement.storage.object_store import create_s3_filesystem

WEB = Path(__file__).parent / "web"
BUCKETS = ("bronze", "silver", "gold")


def listing(fs, bucket, prefix, token):
    if (
        bucket not in BUCKETS
        or len(prefix) > 1024
        or (prefix and not prefix.endswith("/"))
        or any(part in (".", "..") for part in prefix.split("/"))
        or len(token) > 4096
    ):
        raise ValueError("Invalid prefix")
    opts = {"ContinuationToken": token} if token else {}
    rows = fs.call_s3(
        "list_objects_v2", Bucket=bucket, Prefix=prefix, Delimiter="/", MaxKeys=200, **opts
    )
    dirs = [{"key": r["Prefix"], "dir": True} for r in rows.get("CommonPrefixes", [])]
    files = [
        {
            "key": f["Key"],
            "bytes": f["Size"],
            "modified": f["LastModified"].isoformat(),
            "etag": f.get("ETag", "").strip('"'),
        }
        for f in rows.get("Contents", [])
        if f["Key"] != prefix
    ]
    return {"items": dirs + files, "next": rows.get("NextContinuationToken")}


def objects(request):
    p = request.query_params
    try:
        return JSONResponse(
            listing(
                create_s3_filesystem(),
                p.get("bucket", "bronze"),
                p.get("prefix", ""),
                p.get("token", ""),
            )
        )
    except ValueError:
        return JSONResponse({"error": "Đường dẫn không hợp lệ."}, 400)
    except Exception:
        logging.getLogger(__name__).exception("Object listing failed")
        return JSONResponse({"error": "Không đọc được danh sách đối tượng."}, 503)


def static(request):
    file = request.path_params.get("file", "storage.html")
    if file not in {"storage.html", "storage.js", "style.css"} or not (WEB / file).is_file():
        return JSONResponse({}, 404)
    return FileResponse(WEB / file)


app = Starlette(
    routes=[
        Route("/api/objects", objects),
        Route("/", static),
        Route("/s3/", static),
        Route("/{file}", static),
    ]
)
app.add_middleware(TrustedHostMiddleware, allowed_hosts=["127.0.0.1", "localhost"])


async def headers(request, call_next):
    response = await call_next(request)
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["Referrer-Policy"] = "no-referrer"
    response.headers["Content-Security-Policy"] = (
        "default-src 'self'; img-src 'self' data: blob:; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'; object-src 'none'"
    )
    response.headers["Cache-Control"] = (
        "no-store" if request.url.path.startswith("/api/") else "no-cache"
    )
    return response


app.add_middleware(BaseHTTPMiddleware, dispatch=headers)

if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=8090, access_log=False)
