#!/usr/bin/env python3
"""把插件索引、安装包、图标和商店榜单同步到 S3。

S3 对象布局（与 raw.aivapp.cn 对应）：
  index.json
  plugins/<plugin-id>/<version>/<plugin-id>_<version>.zip
  icons/<plugin-id>/<原图标文件名>
  data/stats.json

规则：
  - 安装包按 index.json 当前版本补齐，S3 已有非空对象直接跳过；
  - 图标同步并覆盖更新，内容未变化时跳过；
  - 对象自带缓存头：index.json / stats.json 60 秒，安装包 / 图标 1 天；
  - 先同步安装包和图标，最后更新 index.json，避免索引提前指向不存在的包。
"""

import argparse
import hashlib
import io
import json
import mimetypes
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

UA = "aiverse-s3-sync"
MAX_ARCHIVE_BYTES = 16 * 1024 * 1024
MAX_LOGO_BYTES = 1024 * 1024
GITHUB_RULES_OWNER = os.environ.get("GITHUB_RULES_OWNER", "yhdmgf")
GITHUB_RULES_REPO = os.environ.get("GITHUB_RULES_REPO", "aiverserules")
RETRYABLE_STATUS = {408, 425, 429, 500, 502, 503, 504}
REPOSITORY_RE = re.compile(r"^https://github\.com/([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+)/?$")
SAFE_PATH_RE = re.compile(r"^[A-Za-z0-9._-]+$")

S3_BUCKET = os.environ.get("S3_BUCKET", "bucket-hpa132")
S3_REGION = os.environ.get("S3_REGION", "ap-southeast-2")
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", f"https://s3.dualstack.{S3_REGION}.amazonaws.com")
S3_ACCESS_KEY_ID = os.environ.get("S3_ACCESS_KEY_ID", "")
S3_SECRET_ACCESS_KEY = os.environ.get("S3_SECRET_ACCESS_KEY", "")
GITHUB_TOKEN = os.environ.get("GITHUB_TOKEN", "")

CACHE_INDEX = "public, max-age=60"
CACHE_ASSET = "public, max-age=86400"
CONTENT_TYPE_JSON = "application/json; charset=utf-8"
CONTENT_TYPE_ZIP = "application/zip"

ICON_CONTENT_TYPES = {
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".gif": "image/gif",
    ".webp": "image/webp",
    ".svg": "image/svg+xml",
    ".ico": "image/x-icon",
}


def sanitize(text: str) -> str:
    for secret in (S3_ACCESS_KEY_ID, S3_SECRET_ACCESS_KEY, GITHUB_TOKEN):
        if secret:
            text = text.replace(secret, "***")
    return text


def s3_client():
    if not S3_ACCESS_KEY_ID or not S3_SECRET_ACCESS_KEY:
        raise RuntimeError("缺少 S3_ACCESS_KEY_ID 或 S3_SECRET_ACCESS_KEY")
    return boto3.client(
        "s3",
        region_name=S3_REGION,
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=S3_ACCESS_KEY_ID,
        aws_secret_access_key=S3_SECRET_ACCESS_KEY,
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            connect_timeout=15,
            read_timeout=120,
            retries={"max_attempts": 3, "mode": "standard"},
        ),
    )


def github_headers(url: str):
    headers = {"User-Agent": UA}
    if GITHUB_TOKEN and url.startswith("https://api.github.com/"):
        headers["Authorization"] = f"Bearer {GITHUB_TOKEN}"
    return headers


def github_json(url: str):
    request = urllib.request.Request(url, headers=github_headers(url))
    with urllib.request.urlopen(request, timeout=60) as response:
        return json.loads(response.read().decode("utf-8"))


def release_asset_url(plugin: dict) -> str:
    plugin_id = plugin["id"]
    version = plugin["version"]
    match = REPOSITORY_RE.fullmatch(plugin.get("repository") or "")
    if not match:
        raise RuntimeError(f"repository 不是 GitHub 仓库地址: {plugin.get('repository')!r}")
    owner, repo = match.groups()
    repo = repo.removesuffix(".git")
    releases = github_json(f"https://api.github.com/repos/{owner}/{repo}/releases?per_page=100")
    wanted = f"{plugin_id}_{version}.zip"
    for release in releases if isinstance(releases, list) else []:
        if release.get("draft"):
            continue
        for asset in release.get("assets", []):
            if asset.get("name") == wanted:
                url = asset.get("browser_download_url")
                if isinstance(url, str) and url.startswith("https://"):
                    return url
                raise RuntimeError(f"Release 资产 {wanted} 缺少合法下载地址")
    raise RuntimeError(f"仓库 {owner}/{repo} 未找到 Release 资产 {wanted}")


def resolve_package_url(plugin: dict) -> str:
    package_url = plugin.get("package_url")
    if package_url:
        if not isinstance(package_url, str) or not package_url.startswith("https://"):
            raise RuntimeError(f"package_url 非法: {package_url!r}")
        return package_url
    return release_asset_url(plugin)


def download_bytes(url: str, max_bytes: int = MAX_ARCHIVE_BYTES) -> bytes:
    request = urllib.request.Request(url, headers=github_headers(url))
    last_error = None
    for attempt in range(3):
        try:
            with urllib.request.urlopen(request, timeout=180) as response:
                data = response.read(max_bytes + 1)
            if len(data) > max_bytes:
                raise RuntimeError(f"文件超过 {max_bytes // 1024} KiB 上限")
            return data
        except urllib.error.HTTPError as exc:
            last_error = exc
            if exc.code not in RETRYABLE_STATUS or attempt == 2:
                raise
        except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
            last_error = exc
            if attempt == 2:
                raise
        time.sleep(2 * (attempt + 1))
    raise RuntimeError(f"下载失败: {last_error}")


def verify_package(data: bytes, plugin_id: str, version: str):
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            manifest = json.loads(archive.read("plugin.json").decode("utf-8"))
    except Exception as exc:
        raise RuntimeError(f"安装包无法读取 plugin.json: {exc}") from exc
    if manifest.get("id") != plugin_id:
        raise RuntimeError(f"包内 id={manifest.get('id')!r} 与索引 {plugin_id!r} 不一致")
    if manifest.get("version") != version:
        raise RuntimeError(f"包内 version={manifest.get('version')!r} 与索引 {version!r} 不一致")


def verify_logo(data: bytes, plugin_id: str):
    if not data:
        raise RuntimeError(f"{plugin_id} 图标为空")
    if len(data) > MAX_LOGO_BYTES:
        raise RuntimeError(f"{plugin_id} 图标超过 1 MiB")
    is_image = (
        data.startswith(b"\x89PNG\r\n\x1a\n")
        or data.startswith(b"\xff\xd8\xff")
        or data[:6] in (b"GIF87a", b"GIF89a")
        or (data[:4] == b"RIFF" and data[8:12] == b"WEBP")
        or data.lstrip().lower().startswith(b"<svg")
    )
    if not is_image:
        raise RuntimeError(f"{plugin_id} 图标不是有效图片")


def head_object(client, key: str):
    try:
        return client.head_object(Bucket=S3_BUCKET, Key=key)
    except ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code", ""))
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if code in ("404", "NoSuchKey", "NotFound") or status == 404:
            return None
        raise


def put_object(client, key: str, body: bytes, content_type: str, cache_control: str):
    client.put_object(
        Bucket=S3_BUCKET,
        Key=key,
        Body=body,
        ContentType=content_type,
        CacheControl=cache_control,
    )


def sync_packages(index: dict, client):
    errors = []
    downloaded = 0
    skipped = 0

    for plugin in index.get("plugins", []):
        plugin_id = plugin.get("id")
        version = plugin.get("version")
        if not isinstance(plugin_id, str) or not isinstance(version, str):
            errors.append(f"{plugin_id!r}: 缺少 id 或 version，无法归档")
            continue
        if not SAFE_PATH_RE.fullmatch(plugin_id) or not SAFE_PATH_RE.fullmatch(version):
            errors.append(f"{plugin_id}: id/version 含非法路径字符，跳过")
            continue

        key = f"plugins/{plugin_id}/{version}/{plugin_id}_{version}.zip"
        try:
            existing = head_object(client, key)
            if existing and int(existing.get("ContentLength", 0)) > 0:
                print(f"跳过已有: {key}")
                skipped += 1
                continue

            url = resolve_package_url(plugin)
            data = download_bytes(url)
            verify_package(data, plugin_id, version)
            put_object(client, key, data, CONTENT_TYPE_ZIP, CACHE_ASSET)
            print(f"已同步: {key} ({len(data)} bytes)")
            downloaded += 1
        except Exception as exc:
            message = f"{plugin_id} {version}: {sanitize(str(exc))}"
            print(f"失败: {message}", file=sys.stderr)
            errors.append(message)

    print(f"插件包处理完成：新增 {downloaded} 个，已存在 {skipped} 个，失败 {len(errors)} 个")
    return errors


def sync_icons(index: dict, client):
    errors = []
    uploaded = 0
    unchanged = 0
    for plugin in index.get("plugins", []):
        plugin_id = plugin.get("id")
        logo = plugin.get("logo")
        if not isinstance(plugin_id, str) or not isinstance(logo, str) or not logo:
            continue
        if not SAFE_PATH_RE.fullmatch(plugin_id):
            errors.append(f"{plugin_id!r}: 插件 ID 含非法路径字符，跳过图标")
            continue
        if not logo.startswith("https://"):
            errors.append(f"{plugin_id}: logo 不是 https 地址，跳过")
            continue
        raw_path = urllib.parse.urlparse(logo).path.rstrip("/")
        file_name = urllib.parse.unquote(raw_path.rsplit("/", 1)[-1])
        if not file_name or not SAFE_PATH_RE.fullmatch(file_name):
            errors.append(f"{plugin_id}: 图标文件名非法 {file_name!r}")
            continue

        key = f"icons/{plugin_id}/{file_name}"
        try:
            data = download_bytes(logo, max_bytes=MAX_LOGO_BYTES)
            verify_logo(data, plugin_id)
            md5 = hashlib.md5(data).hexdigest()
            existing = head_object(client, key)
            etag = str((existing or {}).get("ETag", "")).strip('"')
            if existing and "-" not in etag and etag.lower() == md5:
                print(f"跳过未变化图标: {key}")
                unchanged += 1
                continue

            content_type = ICON_CONTENT_TYPES.get(Path(file_name).suffix.lower())
            if not content_type:
                content_type = mimetypes.guess_type(file_name)[0] or "application/octet-stream"
            put_object(client, key, data, content_type, CACHE_ASSET)
            print(f"已同步图标: {key} ({len(data)} bytes)")
            uploaded += 1
        except Exception as exc:
            message = f"{plugin_id} 图标同步失败: {sanitize(str(exc))}"
            print(f"失败: {message}", file=sys.stderr)
            errors.append(message)
    print(f"图标处理完成：上传 {uploaded} 个，未变化 {unchanged} 个，失败 {len(errors)} 个")
    return errors


def sync_stats(client):
    url = f"https://raw.githubusercontent.com/{GITHUB_RULES_OWNER}/{GITHUB_RULES_REPO}/data/stats.json"
    try:
        data = download_bytes(url, max_bytes=2 * 1024 * 1024)
        parsed = json.loads(data.decode("utf-8"))
        if not isinstance(parsed, dict):
            raise RuntimeError("stats.json 不是 JSON 对象")
        put_object(client, "data/stats.json", data, CONTENT_TYPE_JSON, CACHE_INDEX)
        print(f"已同步商店榜单: data/stats.json ({len(data)} bytes)")
        return []
    except Exception as exc:
        message = f"商店榜单 stats.json 同步失败: {sanitize(str(exc))}"
        print(f"警告: {message}", file=sys.stderr)
        return [message]


def sync_index(index_path: Path, client):
    data = index_path.read_bytes()
    json.loads(data.decode("utf-8"))
    put_object(client, "index.json", data, CONTENT_TYPE_JSON, CACHE_INDEX)
    print(f"已同步索引: index.json ({len(data)} bytes)")


def main(argv=None):
    parser = argparse.ArgumentParser(description="同步索引、插件包、图标与榜单到 S3")
    parser.add_argument("--source", type=Path, default=Path(__file__).resolve().parent.parent)
    parser.add_argument("--dry-run", action="store_true", help="只检查索引与配置，不上传 S3")
    args = parser.parse_args(argv)

    source = args.source.resolve()
    index_path = source / "index.json"
    if not index_path.is_file():
        raise RuntimeError(f"找不到索引文件: {index_path}")

    index = json.loads(index_path.read_text(encoding="utf-8"))
    if not isinstance(index, dict) or not isinstance(index.get("plugins"), list):
        raise RuntimeError("index.json 格式不正确")

    if args.dry_run:
        print(f"dry-run: index.json 含 {len(index['plugins'])} 个插件；bucket={S3_BUCKET} endpoint={S3_ENDPOINT}")
        return 0

    client = s3_client()
    errors = sync_packages(index, client)
    errors += sync_icons(index, client)
    errors += sync_stats(client)
    sync_index(index_path, client)
    if errors:
        print(f"有 {len(errors)} 项内容未能同步到 S3", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
