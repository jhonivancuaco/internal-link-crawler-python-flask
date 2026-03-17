from __future__ import annotations

from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed
from copy import deepcopy
import json
from pathlib import Path
import sqlite3
from threading import Lock, Thread
from time import sleep, time
from typing import Any
from urllib.parse import urljoin, urlparse, urlunparse
from urllib.robotparser import RobotFileParser

import requests
from bs4 import BeautifulSoup
from flask import Flask, jsonify, render_template, request
from urllib3 import disable_warnings
from urllib3.exceptions import InsecureRequestWarning


app = Flask(__name__)
disable_warnings(InsecureRequestWarning)

SESSION = requests.Session()
SESSION.headers.update(
    {
        "User-Agent": (
            "Mozilla/5.0 (compatible; InternalLinkCrawler/1.0; +https://localhost)"
        )
    }
)

MAX_PAGES = 999999999999
REQUEST_TIMEOUT = 10
METADATA_REQUEST_TIMEOUT = 5
EXTERNAL_STATUS_WORKERS = 8
CRAWLER_USER_AGENT = "InternalLinkCrawler/1.0"
DB_PATH = Path(__file__).with_name("crawler.sqlite3")
DEFAULT_MAX_PAGES = 10000
PERSIST_INTERVAL_SECONDS = 1.0


CRAWL_RESULTS: dict[str, dict[str, Any]] = {}
CRAWL_LOCK = Lock()


@app.after_request
def add_no_store_headers(response):
    if request.path.startswith("/api/"):
        response.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
        response.headers["Pragma"] = "no-cache"
        response.headers["Expires"] = "0"
    return response


def get_db_connection() -> sqlite3.Connection:
    connection = sqlite3.connect(DB_PATH)
    connection.row_factory = sqlite3.Row
    return connection


def init_db() -> None:
    with get_db_connection() as connection:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS crawls (
                id TEXT PRIMARY KEY,
                start_url TEXT NOT NULL,
                ignore_restrictions INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL,
                visited_count INTEGER NOT NULL DEFAULT 0,
                result_count INTEGER NOT NULL DEFAULT 0,
                error TEXT NOT NULL DEFAULT '',
                updated_at REAL NOT NULL,
                payload_json TEXT NOT NULL
            )
            """
        )
        connection.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_crawls_start_url_updated_at
            ON crawls (start_url, updated_at DESC)
            """
        )


def persist_crawl_state(crawl_state: dict[str, Any]) -> None:
    payload = {
        key: value for key, value in crawl_state.items() if not str(key).startswith("_")
    }
    with get_db_connection() as connection:
        connection.execute(
            """
            INSERT INTO crawls (
                id,
                start_url,
                ignore_restrictions,
                status,
                visited_count,
                result_count,
                error,
                updated_at,
                payload_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
                start_url = excluded.start_url,
                ignore_restrictions = excluded.ignore_restrictions,
                status = excluded.status,
                visited_count = excluded.visited_count,
                result_count = excluded.result_count,
                error = excluded.error,
                updated_at = excluded.updated_at,
                payload_json = excluded.payload_json
            """,
            (
                crawl_state["id"],
                crawl_state["start_url"],
                1 if crawl_state["ignore_restrictions"] else 0,
                crawl_state["status"],
                crawl_state["visited_count"],
                crawl_state["result_count"],
                crawl_state.get("error", ""),
                time(),
                json.dumps(payload),
            ),
        )


def snapshot_crawl_state_for_persist(
    crawl_id: str, *, force: bool = False
) -> dict[str, Any] | None:
    now = time()
    with CRAWL_LOCK:
        crawl_state = CRAWL_RESULTS.get(crawl_id)
        if not crawl_state:
            return None
        last_persisted_at = float(crawl_state.get("_last_persisted_at") or 0.0)
        is_dirty = bool(crawl_state.get("_dirty"))
        if not force and not is_dirty:
            return None
        if not force and (now - last_persisted_at) < PERSIST_INTERVAL_SECONDS:
            return
        crawl_state["_last_persisted_at"] = now
        crawl_state["_dirty"] = False
        return deepcopy(crawl_state)


def persist_crawl_snapshot(
    crawl_id: str, *, force: bool = False
) -> dict[str, Any] | None:
    state_snapshot = snapshot_crawl_state_for_persist(crawl_id, force=force)
    if state_snapshot is None:
        return None
    persist_crawl_state(state_snapshot)
    return state_snapshot


def mark_crawl_dirty(crawl_state: dict[str, Any]) -> None:
    crawl_state["_dirty"] = True


def save_crawl_progress_loop(crawl_id: str) -> None:
    while True:
        snapshot = persist_crawl_snapshot(crawl_id)
        with CRAWL_LOCK:
            crawl_state = CRAWL_RESULTS.get(crawl_id)
            if not crawl_state:
                return
            status = str(crawl_state.get("status") or "")
            has_pending_changes = bool(crawl_state.get("_dirty"))
        if status != "running":
            if has_pending_changes or snapshot is None:
                persist_crawl_snapshot(crawl_id, force=True)
            return
        sleep(PERSIST_INTERVAL_SECONDS)


def load_crawl_by_id(crawl_id: str) -> dict[str, Any] | None:
    with get_db_connection() as connection:
        row = connection.execute(
            "SELECT payload_json FROM crawls WHERE id = ?",
            (crawl_id,),
        ).fetchone()
    if not row:
        return None
    crawl = json.loads(row["payload_json"])
    return recover_persisted_crawl_state(crawl)


def recover_persisted_crawl_state(crawl: dict[str, Any]) -> dict[str, Any]:
    if crawl.get("status") != "running":
        return crawl

    crawl["status"] = "stopped"
    if not crawl.get("error"):
        crawl["error"] = "Recovered interrupted crawl from saved state."
    persist_crawl_state(crawl)
    return crawl


def refresh_pending_external_rows_in_crawl(crawl: dict[str, Any]) -> bool:
    results = crawl.get("results", [])
    updated = False
    for index, row in enumerate(results):
        if row.get("link_scope") != "external":
            continue
        if str(row.get("http_status") or "").strip():
            continue
        refreshed_row = refresh_result_row(
            str(row.get("url") or ""),
            "external",
            row,
        )
        results[index] = refreshed_row
        updated = True
    if updated:
        crawl["result_count"] = len(results)
    return updated


def crawl_preference_key(crawl: dict[str, Any]) -> tuple[int, int, int]:
    status = str(crawl.get("status") or "")
    result_count = int(crawl.get("result_count") or len(crawl.get("results", [])) or 0)
    visited_count = int(crawl.get("visited_count") or 0)
    crawl_id_raw = str(crawl.get("id") or "0")
    try:
        crawl_id = int(crawl_id_raw)
    except ValueError:
        crawl_id = 0
    has_meaningful_data = 1 if (result_count > 0 or visited_count > 0) else 0
    is_running = 1 if status == "running" else 0
    return (has_meaningful_data, is_running, crawl_id)


def pick_preferred_crawl(crawls: list[dict[str, Any]]) -> dict[str, Any] | None:
    if not crawls:
        return None
    return max(crawls, key=crawl_preference_key)


def build_lookup_url_variants(start_url: str) -> list[str]:
    parsed = urlparse(start_url)
    host = parsed.netloc.lower()
    path = parsed.path or "/"
    query = parsed.query

    host_variants = {host}
    if host.startswith("www."):
        host_variants.add(host.removeprefix("www."))
    elif host:
        host_variants.add(f"www.{host}")

    variants: set[str] = set()
    for scheme in ("https", "http"):
        for host_variant in host_variants:
            variants.add(
                urlunparse((scheme, host_variant, path, "", query, ""))
            )
    return list(variants)


def find_running_crawl_for_url(start_url: str) -> dict[str, Any] | None:
    candidate_urls = set(build_lookup_url_variants(start_url))
    running_crawls = [
        crawl
        for crawl_id, crawl in CRAWL_RESULTS.items()
        if crawl_id != "latest"
        and isinstance(crawl, dict)
        and crawl.get("start_url") in candidate_urls
        and crawl.get("status") == "running"
    ]
    return pick_preferred_crawl(running_crawls)


def load_latest_crawl_for_url(start_url: str) -> dict[str, Any] | None:
    candidate_urls = build_lookup_url_variants(start_url)

    with get_db_connection() as connection:
        rows = []
        for candidate_url in candidate_urls:
            rows.extend(
                connection.execute(
                    """
                    SELECT payload_json
                    FROM crawls
                    WHERE start_url = ?
                    ORDER BY updated_at DESC
                    LIMIT 50
                    """,
                    (candidate_url,),
                ).fetchall()
            )
    if not rows:
        return None
    crawls = [recover_persisted_crawl_state(json.loads(row["payload_json"])) for row in rows]
    return pick_preferred_crawl(crawls)


def load_latest_crawl() -> dict[str, Any] | None:
    with get_db_connection() as connection:
        rows = connection.execute(
            """
            SELECT payload_json
            FROM crawls
            ORDER BY updated_at DESC
            LIMIT 50
            """
        ).fetchall()
    if not rows:
        return None
    crawls = [recover_persisted_crawl_state(json.loads(row["payload_json"])) for row in rows]
    return pick_preferred_crawl(crawls)


def delete_crawls_for_url(start_url: str) -> None:
    with get_db_connection() as connection:
        connection.execute("DELETE FROM crawls WHERE start_url = ?", (start_url,))


def normalize_url(url: str) -> str:
    parsed = urlparse(url.strip())
    if not parsed.scheme:
        parsed = urlparse(f"https://{url.strip()}")
    cleaned = parsed._replace(fragment="")
    return urlunparse(cleaned)


def validate_start_url(raw_url: str) -> tuple[str | None, str | None]:
    if not raw_url or not raw_url.strip():
        return None, "URL is required."

    normalized = normalize_url(raw_url)
    parsed = urlparse(normalized)
    if parsed.scheme not in {"http", "https"}:
        return None, "URL must start with http:// or https://."
    if not parsed.netloc:
        return None, "Enter a valid website URL."
    if " " in normalized:
        return None, "URL cannot contain spaces."
    return normalized, None


def validate_max_pages(raw_value: Any) -> tuple[int | None, str | None]:
    if raw_value in (None, ""):
        return DEFAULT_MAX_PAGES, None
    try:
        value = int(raw_value)
    except (TypeError, ValueError):
        return None, "Max page limit must be a number."
    if value < 1:
        return None, "Max page limit must be at least 1."
    if value > MAX_PAGES:
        return None, f"Max page limit cannot exceed {MAX_PAGES}."
    return value, None


def detect_resource_type(url: str, content_type: str) -> str:
    parsed = urlparse(url)
    path = parsed.path.lower()
    query = parsed.query.lower()
    content_type = (content_type or "").lower()
    path_name = path.rsplit("/", 1)[-1]

    if "oembed" in path or "embed" in path or "oembed" in query or "embed" in query:
        return "embed"
    if (
        path.endswith(".json")
        or "/wp-json/" in path
        or path.endswith("/wp-json")
        or "application/json" in content_type
    ):
        return "json"
    if (
        path.endswith((".xml", ".rss", ".atom"))
        or path.endswith("/feed")
        or "/feed/" in path
        or path.endswith("sitemap")
        or "xml" in content_type
    ):
        return "xml"
    if (
        path.endswith(".css")
        or path_name == "css"
        or "family=" in query
        or "text/css" in content_type
    ):
        return "css"
    if (
        path.endswith((".js", ".mjs"))
        or path_name == "js"
        or "javascript" in content_type
        or "ecmascript" in content_type
    ):
        return "js"
    if path.endswith(
        (
            ".png",
            ".jpg",
            ".jpeg",
            ".gif",
            ".svg",
            ".webp",
            ".mp4",
            ".mp3",
            ".pdf",
            ".ico",
        )
    ) or content_type.startswith(("image/", "video/", "audio/")):
        return "media"
    if "text/html" in content_type or path.endswith((".html", ".htm", "/")):
        return "html"
    if path.endswith(
        (
            ".txt",
            ".csv",
            ".map",
            ".woff",
            ".woff2",
            ".ttf",
            ".eot",
        )
    ):
        return "other"
    return "other"


def fetch_url(url: str) -> tuple[requests.Response | None, str | None]:
    try:
        response = SESSION.get(
            url, timeout=REQUEST_TIMEOUT, allow_redirects=True, verify=False
        )
        return response, None
    except requests.RequestException as exc:
        return None, str(exc)


def fetch_url_metadata(url: str) -> tuple[requests.Response | None, str | None]:
    try:
        response = SESSION.get(
            url,
            timeout=METADATA_REQUEST_TIMEOUT,
            allow_redirects=True,
            verify=False,
            stream=True,
        )
        return response, None
    except requests.RequestException as exc:
        return None, str(exc)


def should_follow_page_links(html: str, ignore_restrictions: bool) -> bool:
    if ignore_restrictions:
        return True

    soup = BeautifulSoup(html, "html.parser")
    meta = soup.find(
        "meta",
        attrs={"name": lambda value: isinstance(value, str) and value.lower() == "robots"},
    )
    if not meta:
        return True

    content = (meta.get("content") or "").lower()
    return "nofollow" not in content


def extract_links(
    html: str, base_url: str, ignore_restrictions: bool
) -> list[dict[str, str]]:
    soup = BeautifulSoup(html, "html.parser")
    found_links: list[dict[str, str]] = []

    for tag in soup.find_all(["a", "link", "script", "img", "source"]):
        href = tag.get("href") or tag.get("src")
        if not href:
            continue
        if not ignore_restrictions:
            rel_values = {
                value.lower()
                for value in (tag.get("rel") or [])
                if isinstance(value, str)
            }
            if "nofollow" in rel_values:
                continue
        absolute = urljoin(base_url, href.strip())
        parsed = urlparse(absolute)
        if parsed.scheme not in {"http", "https"}:
            continue
        tag_text = tag.get_text(" ", strip=True) or tag.get("alt") or tag.name
        normalized_url = urlunparse(parsed._replace(fragment=""))
        tag_name = tag.name.lower()
        found_links.append(
            {
                "url": normalized_url,
                "tag_text": tag_text,
                "tag_name": tag_name,
            }
        )

    return found_links


def should_queue_for_crawl(link_url: str, tag_name: str) -> bool:
    if tag_name != "a":
        return False

    parsed = urlparse(link_url)
    path = parsed.path.lower()
    query = parsed.query.lower()

    if any(
        path.endswith(extension)
        for extension in (
            ".css",
            ".js",
            ".mjs",
            ".json",
            ".xml",
            ".rss",
            ".atom",
            ".jpg",
            ".jpeg",
            ".png",
            ".gif",
            ".svg",
            ".webp",
            ".pdf",
            ".mp3",
            ".mp4",
            ".ico",
            ".woff",
            ".woff2",
            ".ttf",
            ".eot",
        )
    ):
        return False
    if (
        "/wp-json/" in path
        or path.endswith("/wp-json")
        or path.endswith("/feed")
        or "/feed/" in path
        or "oembed" in path
        or "embed" in query
        or "oembed" in query
    ):
        return False
    return True


def load_robot_parser(start_url: str) -> RobotFileParser:
    parsed = urlparse(start_url)
    parser = RobotFileParser()
    parser.set_url(f"{parsed.scheme}://{parsed.netloc}/robots.txt")
    try:
        parser.read()
    except Exception:
        pass
    return parser


def build_status_row(
    index: int,
    url: str,
    response: requests.Response | None,
    error: str | None,
    link_scope: str,
) -> dict[str, Any]:
    if response is None:
        return {
            "id": index,
            "url": url,
            "link_scope": link_scope,
            "http_status": "error",
            "redirected": "no",
            "redirect_status": "",
            "redirect_http_status": "",
            "redirect_url": "",
            "type": "html",
            "error": error or "Request failed",
        }

    redirected = bool(response.history)
    redirect_status = response.history[-1].status_code if response.history else ""
    return {
        "id": index,
        "url": url,
        "link_scope": link_scope,
        "http_status": response.status_code,
        "redirected": "yes" if redirected else "no",
        "redirect_status": redirect_status,
        "redirect_http_status": response.status_code if redirected else "",
        "redirect_url": response.url if redirected else "",
        "type": detect_resource_type(url, response.headers.get("Content-Type", "")),
        "error": "",
    }


def build_result_row(
    index: int, url: str, response: requests.Response | None, error: str | None
) -> dict[str, Any]:
    return build_status_row(index, url, response, error, "internal")


def build_discovered_row(
    index: int, url: str, response: requests.Response | None, error: str | None
) -> dict[str, Any]:
    return build_status_row(index, url, response, error, "external")


def build_pending_external_row(index: int, url: str) -> dict[str, Any]:
    return {
        "id": index,
        "url": url,
        "link_scope": "external",
        "http_status": "",
        "redirected": "",
        "redirect_status": "",
        "redirect_http_status": "",
        "redirect_url": "",
        "type": "",
        "error": "",
    }


def refresh_result_row(
    url: str,
    link_scope: str,
    existing_row: dict[str, Any] | None = None,
) -> dict[str, Any]:
    response, error = fetch_url_metadata(url)
    try:
        row = build_status_row(
            int(existing_row.get("id", 0) if existing_row else 0),
            url,
            response,
            error,
            link_scope,
        )
    finally:
        if response is not None:
            response.close()

    if existing_row:
        row["id"] = existing_row.get("id", row["id"])
    return row


def rebuild_inlinks_for_source_page(
    crawl_data: dict[str, Any],
    source_url: str,
    html: str,
    final_url: str,
    ignore_restrictions: bool,
) -> None:
    inlinks = crawl_data.setdefault("inlinks", {})

    for target_url, records in list(inlinks.items()):
        filtered_records = [
            record
            for record in records
            if str(record.get("source_url") or "") != source_url
        ]
        if filtered_records:
            inlinks[target_url] = filtered_records
        else:
            inlinks[target_url] = []

    for discovered_link in extract_links(html, final_url, ignore_restrictions):
        discovered_url = discovered_link["url"]
        inlinks.setdefault(discovered_url, []).append(
            {
                "source_url": source_url,
                "tag_text": discovered_link["tag_text"],
            }
        )


def reconcile_inlinks_for_target_url(
    crawl_data: dict[str, Any], target_url: str
) -> None:
    existing_records = crawl_data.get("inlinks", {}).get(target_url, [])
    source_urls = {
        str(record.get("source_url") or "")
        for record in existing_records
        if str(record.get("source_url") or "").strip()
    }

    for source_url in source_urls:
        source_row = next(
            (row for row in crawl_data.get("results", []) if row.get("url") == source_url),
            None,
        )
        if source_row and source_row.get("link_scope") != "internal":
            continue

        response, error = fetch_url(source_url)
        try:
            if response is None or error:
                continue
            if "text/html" not in response.headers.get("Content-Type", "").lower():
                continue
            rebuild_inlinks_for_source_page(
                crawl_data,
                source_url,
                response.text,
                response.url,
                bool(crawl_data.get("ignore_restrictions")),
            )
        finally:
            if response is not None:
                response.close()


def create_crawl_state(
    start_url: str, ignore_restrictions: bool, max_pages: int
) -> dict[str, Any]:
    return {
        "id": str(int(time() * 10000)),
        "start_url": start_url,
        "ignore_restrictions": ignore_restrictions,
        "max_pages": max_pages,
        "status": "running",
        "results": [],
        "inlinks": {},
        "error": "",
        "visited_count": 0,
        "result_count": 0,
        "_last_persisted_at": 0.0,
        "_dirty": True,
    }


def crawl_site_incremental(
    crawl_id: str, start_url: str, ignore_restrictions: bool
) -> None:
    try:
        normalized_start = normalize_url(start_url)
        start_host = urlparse(normalized_start).netloc.lower()
        queue: deque[str] = deque([normalized_start])
        visited: set[str] = set()
        known_results: set[str] = set()
        external_urls_to_refresh: list[str] = []
        robot_parser = None if ignore_restrictions else load_robot_parser(normalized_start)
        skipped_by_robots = False

        while queue:
            current = queue.popleft()
            if current in visited:
                continue
            if robot_parser and not robot_parser.can_fetch(CRAWLER_USER_AGENT, current):
                if current == normalized_start and not visited:
                    skipped_by_robots = True
                continue

            with CRAWL_LOCK:
                crawl_state = CRAWL_RESULTS.get(crawl_id)
                if not crawl_state or crawl_state["status"] != "running":
                    return
                if len(visited) >= crawl_state["max_pages"]:
                    break

            visited.add(current)
            response, error = fetch_url(current)
            with CRAWL_LOCK:
                crawl_state = CRAWL_RESULTS.get(crawl_id)
                if not crawl_state or crawl_state["status"] != "running":
                    return
                crawl_state["result_count"] += 1
                row = build_result_row(crawl_state["result_count"], current, response, error)
                crawl_state["inlinks"].setdefault(current, [])
                crawl_state["results"].append(row)
                known_results.add(current)
                crawl_state["visited_count"] = len(visited)
                mark_crawl_dirty(crawl_state)

            if response is None:
                continue

            final_url = response.url
            if urlparse(final_url).netloc.lower() != start_host:
                continue

            if "text/html" not in response.headers.get("Content-Type", "").lower():
                continue
            if not should_follow_page_links(response.text, ignore_restrictions):
                continue

            discovered_inlinks: list[tuple[str, dict[str, str]]] = []
            discovered_queue_urls: list[str] = []
            discovered_external_rows: list[dict[str, Any]] = []
            for discovered_link in extract_links(
                response.text, final_url, ignore_restrictions
            ):
                discovered_url = discovered_link["url"]
                tag_text = discovered_link["tag_text"]
                tag_name = discovered_link["tag_name"]
                discovered_inlinks.append(
                    (discovered_url, {"source_url": final_url, "tag_text": tag_text})
                )
                if urlparse(discovered_url).netloc.lower() != start_host:
                    if discovered_url not in known_results:
                        known_results.add(discovered_url)
                        external_urls_to_refresh.append(discovered_url)
                        discovered_external_rows.append(
                            build_pending_external_row(0, discovered_url)
                        )
                    continue
                if robot_parser and not robot_parser.can_fetch(
                    CRAWLER_USER_AGENT, discovered_url
                ):
                    continue
                if discovered_url not in known_results and discovered_url not in visited:
                    known_results.add(discovered_url)
                if (
                    should_queue_for_crawl(discovered_url, tag_name)
                    and discovered_url not in visited
                    and discovered_url not in queue
                ):
                    queue.append(discovered_url)
                    discovered_queue_urls.append(discovered_url)

            with CRAWL_LOCK:
                crawl_state = CRAWL_RESULTS.get(crawl_id)
                if not crawl_state or crawl_state["status"] != "running":
                    return
                for discovered_url, record in discovered_inlinks:
                    crawl_state["inlinks"].setdefault(discovered_url, []).append(record)
                for discovered_url in discovered_queue_urls:
                    crawl_state["inlinks"].setdefault(discovered_url, [])
                for discovered_row in discovered_external_rows:
                    crawl_state["result_count"] += 1
                    discovered_row["id"] = crawl_state["result_count"]
                    crawl_state["results"].append(discovered_row)
                    crawl_state["inlinks"].setdefault(discovered_row["url"], [])
                mark_crawl_dirty(crawl_state)

        with CRAWL_LOCK:
            crawl_state = CRAWL_RESULTS.get(crawl_id)
            if not crawl_state or crawl_state["status"] != "running":
                return
            external_rows_by_url = {
                str(row.get("url") or ""): row
                for row in crawl_state["results"]
                if row.get("link_scope") == "external"
            }

        refresh_candidates = [
            (external_url, external_rows_by_url[external_url])
            for external_url in external_urls_to_refresh
            if external_url in external_rows_by_url
        ]
        if refresh_candidates:
            with ThreadPoolExecutor(max_workers=EXTERNAL_STATUS_WORKERS) as executor:
                future_map = {
                    executor.submit(
                        refresh_result_row,
                        external_url,
                        "external",
                        existing_row,
                    ): external_url
                    for external_url, existing_row in refresh_candidates
                }
                for future in as_completed(future_map):
                    refreshed_row = future.result()
                    external_url = future_map[future]
                    with CRAWL_LOCK:
                        crawl_state = CRAWL_RESULTS.get(crawl_id)
                        if not crawl_state or crawl_state["status"] != "running":
                            return
                        for index, row in enumerate(crawl_state["results"]):
                            if (
                                row.get("url") == external_url
                                and row.get("link_scope") == "external"
                            ):
                                crawl_state["results"][index] = refreshed_row
                                break
                        mark_crawl_dirty(crawl_state)

        with CRAWL_LOCK:
            crawl_state = CRAWL_RESULTS.get(crawl_id)
            if crawl_state and crawl_state["status"] == "running":
                if skipped_by_robots and not visited and not crawl_state["results"]:
                    crawl_state["error"] = (
                        "Crawl blocked by robots.txt for the start URL. "
                        "Enable 'Ignore robots.txt & nofollow' to crawl this site."
                    )
                crawl_state["status"] = "completed"
                mark_crawl_dirty(crawl_state)
    except Exception as exc:
        with CRAWL_LOCK:
            crawl_state = CRAWL_RESULTS.get(crawl_id)
            if crawl_state:
                crawl_state["status"] = "failed"
                crawl_state["error"] = str(exc)
                mark_crawl_dirty(crawl_state)


@app.get("/")
def index() -> str:
    requested_url = (request.args.get("url") or "").strip()
    normalized_url = ""
    if requested_url:
        normalized_url = normalize_url(requested_url)
    return render_template("index.html", initial_url=normalized_url)


@app.post("/api/crawl")
def api_crawl():
    payload = request.get_json(silent=True) or {}
    target_url = (payload.get("url") or "").strip()
    ignore_restrictions = bool(payload.get("ignore_restrictions"))
    max_pages, max_pages_error = validate_max_pages(payload.get("max_pages"))
    normalized_url, error = validate_start_url(target_url)
    if error:
        return jsonify({"error": error}), 400
    if max_pages_error:
        return jsonify({"error": max_pages_error}), 400

    with CRAWL_LOCK:
        running_crawl = find_running_crawl_for_url(normalized_url)
        if running_crawl is not None:
            return (
                jsonify(
                    {
                        "error": "This site is already being crawled.",
                        "crawl_id": running_crawl["id"],
                        "status": running_crawl["status"],
                    }
                ),
                409,
            )

        crawl_state = create_crawl_state(normalized_url, ignore_restrictions, max_pages)
        crawl_id = crawl_state["id"]
        CRAWL_RESULTS["latest"] = crawl_state
        CRAWL_RESULTS[crawl_id] = crawl_state
    persist_crawl_snapshot(crawl_id, force=True)

    persist_thread = Thread(
        target=save_crawl_progress_loop,
        args=(crawl_id,),
        daemon=True,
    )
    persist_thread.start()

    thread = Thread(
        target=crawl_site_incremental,
        args=(crawl_id, normalized_url, ignore_restrictions),
        daemon=True,
    )
    thread.start()
    return jsonify({"crawl_id": crawl_id, "status": "running"})


@app.post("/api/check-url")
def api_check_url():
    payload = request.get_json(silent=True) or {}
    target_url = (payload.get("url") or "").strip()
    crawl_id = str(payload.get("crawl_id") or "").strip()
    link_scope = str(payload.get("link_scope") or "").strip().lower() or "internal"

    normalized_url, error = validate_start_url(target_url)
    if error:
        return jsonify({"error": error}), 400
    if link_scope not in {"internal", "external"}:
        link_scope = "internal"

    crawl_data = None
    if crawl_id:
        with CRAWL_LOCK:
            crawl_data = CRAWL_RESULTS.get(crawl_id)
        if crawl_data is None:
            crawl_data = load_crawl_by_id(crawl_id)

    existing_row = None
    if crawl_data:
        existing_row = next(
            (row for row in crawl_data.get("results", []) if row.get("url") == normalized_url),
            None,
        )
        if existing_row and existing_row.get("link_scope") in {"internal", "external"}:
            link_scope = existing_row["link_scope"]

    refreshed_row = refresh_result_row(normalized_url, link_scope, existing_row)

    if crawl_data and link_scope == "internal":
        page_response, page_error = fetch_url(normalized_url)
        try:
            if (
                page_response is not None
                and not page_error
                and "text/html" in page_response.headers.get("Content-Type", "").lower()
            ):
                rebuild_inlinks_for_source_page(
                    crawl_data,
                    normalized_url,
                    page_response.text,
                    page_response.url,
                    bool(crawl_data.get("ignore_restrictions")),
                )
        finally:
            if page_response is not None:
                page_response.close()
    elif crawl_data:
        reconcile_inlinks_for_target_url(crawl_data, normalized_url)

    should_remove_row = False
    if crawl_data and link_scope == "external":
        remaining_inlinks = crawl_data.get("inlinks", {}).get(normalized_url, [])
        should_remove_row = len(remaining_inlinks) == 0

    if crawl_data and existing_row:
        if should_remove_row:
            crawl_data["results"] = [
                row for row in crawl_data["results"] if row.get("url") != normalized_url
            ]
            crawl_data.get("inlinks", {}).pop(normalized_url, None)
        else:
            for index, row in enumerate(crawl_data["results"]):
                if row.get("url") == normalized_url:
                    crawl_data["results"][index] = refreshed_row
                    break
        crawl_data["result_count"] = len(crawl_data["results"])
        persisted_in_memory = False
        with CRAWL_LOCK:
            if crawl_id in CRAWL_RESULTS:
                CRAWL_RESULTS[crawl_id] = crawl_data
                persisted_in_memory = True
            latest_crawl = CRAWL_RESULTS.get("latest")
            if isinstance(latest_crawl, dict) and latest_crawl.get("id") == crawl_id:
                CRAWL_RESULTS["latest"] = crawl_data
                persisted_in_memory = True
            mark_crawl_dirty(crawl_data)
        if persisted_in_memory:
            persist_crawl_snapshot(crawl_id, force=True)
        else:
            persist_crawl_state(crawl_data)

    return jsonify({"row": None if should_remove_row else refreshed_row, "removed": should_remove_row})


@app.get("/api/crawl/<crawl_id>")
def api_crawl_status(crawl_id: str):
    with CRAWL_LOCK:
        crawl_data = CRAWL_RESULTS.get(crawl_id)
    if not crawl_data:
        crawl_data = load_crawl_by_id(crawl_id)
    if not crawl_data:
        return jsonify({"error": "Crawl not found."}), 404
    if crawl_data.get("status") in {"completed", "stopped", "failed"}:
        if refresh_pending_external_rows_in_crawl(crawl_data):
            if crawl_id in CRAWL_RESULTS:
                with CRAWL_LOCK:
                    if crawl_id in CRAWL_RESULTS:
                        CRAWL_RESULTS[crawl_id] = crawl_data
                    latest_crawl = CRAWL_RESULTS.get("latest")
                    if isinstance(latest_crawl, dict) and latest_crawl.get("id") == crawl_id:
                        CRAWL_RESULTS["latest"] = crawl_data
                    mark_crawl_dirty(crawl_data)
                persist_crawl_snapshot(crawl_id, force=True)
            else:
                persist_crawl_state(crawl_data)
    return jsonify(crawl_data)


@app.post("/api/crawl/<crawl_id>/stop")
def api_crawl_stop(crawl_id: str):
    with CRAWL_LOCK:
        crawl_data = CRAWL_RESULTS.get(crawl_id)
        if crawl_data:
            crawl_data["status"] = "stopped"
            mark_crawl_dirty(crawl_data)
        else:
            crawl_data = None
    if crawl_data:
        persist_crawl_snapshot(crawl_id, force=True)
        return jsonify({"status": "stopped"})

    crawl_data = load_crawl_by_id(crawl_id)
    if not crawl_data:
        return jsonify({"error": "Crawl not found."}), 404
    crawl_data["status"] = "stopped"
    persist_crawl_state(crawl_data)
    return jsonify({"status": "stopped"})


@app.get("/api/crawl-latest")
def api_crawl_latest():
    with CRAWL_LOCK:
        crawl_data = CRAWL_RESULTS.get("latest")
    if not crawl_data:
        crawl_data = load_latest_crawl()
    if not crawl_data:
        return jsonify({"error": "No crawl data available yet."}), 404
    if crawl_data.get("status") in {"completed", "stopped", "failed"}:
        crawl_id = str(crawl_data.get("id") or "")
        if refresh_pending_external_rows_in_crawl(crawl_data):
            if crawl_id and crawl_id in CRAWL_RESULTS:
                with CRAWL_LOCK:
                    if crawl_id in CRAWL_RESULTS:
                        CRAWL_RESULTS[crawl_id] = crawl_data
                    CRAWL_RESULTS["latest"] = crawl_data
                    mark_crawl_dirty(crawl_data)
                persist_crawl_snapshot(crawl_id, force=True)
            else:
                persist_crawl_state(crawl_data)
    return jsonify(crawl_data)


@app.get("/api/crawl-by-url")
def api_crawl_by_url():
    target_url = (request.args.get("url") or "").strip()
    normalized_url, error = validate_start_url(target_url)
    if error:
        return jsonify({"error": error}), 400

    with CRAWL_LOCK:
        crawl_candidates = [
            crawl
            for crawl in CRAWL_RESULTS.values()
            if isinstance(crawl, dict) and crawl.get("start_url") == normalized_url
        ]
        in_memory_crawl = pick_preferred_crawl(crawl_candidates)
    persisted_crawl = load_latest_crawl_for_url(normalized_url)
    crawl_data = pick_preferred_crawl(
        [crawl for crawl in [in_memory_crawl, persisted_crawl] if crawl is not None]
    )
    if crawl_data is None:
        return jsonify({"error": "No crawl data found for this URL."}), 404
    if crawl_data.get("status") in {"completed", "stopped", "failed"}:
        crawl_id = str(crawl_data.get("id") or "")
        if refresh_pending_external_rows_in_crawl(crawl_data):
            if crawl_id and crawl_id in CRAWL_RESULTS:
                with CRAWL_LOCK:
                    if crawl_id in CRAWL_RESULTS:
                        CRAWL_RESULTS[crawl_id] = crawl_data
                    latest_crawl = CRAWL_RESULTS.get("latest")
                    if isinstance(latest_crawl, dict) and latest_crawl.get("id") == crawl_id:
                        CRAWL_RESULTS["latest"] = crawl_data
                    mark_crawl_dirty(crawl_data)
                persist_crawl_snapshot(crawl_id, force=True)
            else:
                persist_crawl_state(crawl_data)
    return jsonify(crawl_data)


@app.delete("/api/crawl-by-url")
def api_delete_crawl_by_url():
    target_url = (request.args.get("url") or "").strip()
    normalized_url, error = validate_start_url(target_url)
    if error:
        return jsonify({"error": error}), 400

    with CRAWL_LOCK:
        to_delete = [
            crawl_id
            for crawl_id, crawl in CRAWL_RESULTS.items()
            if crawl_id != "latest"
            and isinstance(crawl, dict)
            and crawl.get("start_url") == normalized_url
        ]
        for crawl_id in to_delete:
            del CRAWL_RESULTS[crawl_id]
        latest_crawl = CRAWL_RESULTS.get("latest")
        if (
            isinstance(latest_crawl, dict)
            and latest_crawl.get("start_url") == normalized_url
        ):
            del CRAWL_RESULTS["latest"]

    delete_crawls_for_url(normalized_url)
    return jsonify({"status": "deleted"})


@app.get("/api/inlinks")
def api_inlinks():
    target_url = (request.args.get("url") or "").strip()
    crawl_id = (request.args.get("crawl_id") or "").strip()
    with CRAWL_LOCK:
        crawl_data = CRAWL_RESULTS.get(crawl_id or "latest")
    if not crawl_data:
        crawl_data = load_crawl_by_id(crawl_id) if crawl_id else load_latest_crawl()
    if not crawl_data:
        return jsonify({"error": "No crawl data available yet."}), 400

    rows = crawl_data["inlinks"].get(target_url)
    if rows is None:
        matched_row = next(
            (row for row in crawl_data["results"] if row["url"] == target_url), None
        )
        if matched_row and matched_row["redirect_url"]:
            rows = crawl_data["inlinks"].get(matched_row["redirect_url"], [])
        else:
            rows = []
    data = [
        {"id": index, "inlink_url": row["source_url"], "html_tag_text": row["tag_text"]}
        for index, row in enumerate(rows, start=1)
    ]
    return jsonify({"rows": data})


init_db()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5050, debug=True)
