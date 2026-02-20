#!/usr/bin/env python3
"""
Channel-wide YouTube comments collector (Uploads playlist based)

Auth:
  - YouTube Data API v3 (API Key)
  - Env: YOUTUBE_API_KEY

Usage:
  python3 channel_comments.py --channel-id <UC...> [options]

What it does:
  1) channels.list -> uploads playlist id
  2) playlistItems.list -> video_id list (optionally filtered by uploaded date range)
  3) For each video_id -> collect comments (top + replies) into JSONL file
     (same schema style as comments.py: first line video_info, then comment rows)

Filters:
  - --from YYYY-MM-DD  (video upload date >= from)
  - --to   YYYY-MM-DD  (video upload date <= to)
  - --max-videos N     (take newest N videos after filtering)
  - --per-video-max-pages N  (limit commentThreads pages per video; 0=all)
  - --no-replies       (skip replies)

Output:
  - default: per-video JSONL files in --out-dir

Resume / Retry:
  - download_list (default: <out-dir>/download_list.jsonl)
    * prevents re-downloading same video_id across runs (title changes don't matter)
  - --retry-failed
    * retry only videos whose last download_list status is "fail"
"""

from __future__ import annotations

import argparse
import json
import os
import random
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor, Future, as_completed
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Dict, Iterator, List, Optional, Tuple
from urllib.parse import quote
import urllib.request
import urllib.error

YOUTUBE_API_BASE = "https://www.googleapis.com/youtube/v3"

_ALLOWED_RE = re.compile(r"[^0-9A-Za-z가-힣_-]+")
_WS_RE = re.compile(r"\s+")
_UNDERSCORE_RE = re.compile(r"_+")


# ----------------------------
# Small utilities
# ----------------------------
def iso_to_epoch_seconds(iso_str: Optional[str]) -> Optional[int]:
    if not iso_str:
        return None
    s = iso_str.strip()
    try:
        if s.endswith("Z"):
            dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        else:
            dt = datetime.fromisoformat(s)
        return int(dt.timestamp())
    except Exception:
        return None


def date_ymd_to_epoch_start(ymd: str) -> int:
    # YYYY-MM-DD -> epoch at 00:00:00 UTC
    dt = datetime.strptime(ymd, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    return int(dt.timestamp())


def date_ymd_to_epoch_end(ymd: str) -> int:
    # YYYY-MM-DD -> epoch at 23:59:59 UTC
    dt = datetime.strptime(ymd, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    return int(dt.timestamp()) + 24 * 3600 - 1


def now_epoch_seconds() -> int:
    return int(time.time())


def sleep_backoff(attempt: int) -> None:
    time.sleep(min(2 ** attempt, 32) + random.random() * 0.25)


def print_progress_line(line: str) -> None:
    sys.stdout.write("\r" + line)
    sys.stdout.flush()


def sanitize_title_for_filename(title: str, max_len: int = 40) -> str:
    s = (title or "").strip()
    s = _WS_RE.sub("_", s)
    s = _ALLOWED_RE.sub("", s)
    s = _UNDERSCORE_RE.sub("_", s)
    s = s.strip("_")
    if len(s) > max_len:
        s = s[:max_len].rstrip("_")
    return s or "untitled"


def unique_output_path(base_dir: str, video_title: str, suffix: str, video_id: str) -> str:
    os.makedirs(base_dir, exist_ok=True)
    base = sanitize_title_for_filename(video_title, max_len=40)

    p1 = os.path.join(base_dir, f"{base}{suffix}")
    if not os.path.exists(p1):
        return p1

    p2 = os.path.join(base_dir, f"{base}__{video_id}{suffix}")
    if not os.path.exists(p2):
        return p2

    i = 2
    while True:
        pi = os.path.join(base_dir, f"{base}__{video_id}__{i}{suffix}")
        if not os.path.exists(pi):
            return pi
        i += 1


# ----------------------------
# HTTP client (stdlib only)
# ----------------------------
@dataclass
class YouTubeClient:
    api_key: str
    timeout: int = 30
    user_agent: str = "yt-channel-comments/1.0"

    def request(self, endpoint: str, params: Dict[str, str], retries: int = 7) -> Dict:
        params = dict(params)
        params["key"] = self.api_key

        query = "&".join(f"{quote(str(k))}={quote(str(v))}" for k, v in params.items())
        url = f"{YOUTUBE_API_BASE}/{endpoint}?{query}"

        last_err: Optional[Exception] = None
        for attempt in range(retries):
            try:
                req = urllib.request.Request(url, headers={"User-Agent": self.user_agent})
                with urllib.request.urlopen(req, timeout=self.timeout) as r:
                    body = r.read().decode("utf-8", errors="replace")
                    return json.loads(body)

            except urllib.error.HTTPError as e:
                if e.code in (429, 500, 502, 503, 504):
                    sleep_backoff(attempt)
                    last_err = e
                    continue
                try:
                    err_body = e.read().decode("utf-8", errors="replace")
                except Exception:
                    err_body = ""
                raise RuntimeError(f"HTTP {e.code}: {err_body[:1000]}") from e

            except (urllib.error.URLError, TimeoutError) as e:
                sleep_backoff(attempt)
                last_err = e
                continue

            except Exception as e:
                sleep_backoff(attempt)
                last_err = e
                continue

        raise RuntimeError(f"API request failed after retries: {last_err}")


# ----------------------------
# Channel -> uploads playlist
# ----------------------------
def get_uploads_playlist_id(yt: YouTubeClient, channel_id: str) -> str:
    fields = "items(contentDetails(relatedPlaylists(uploads)))"
    data = yt.request(
        "channels",
        {
            "part": "contentDetails",
            "id": channel_id,
            "maxResults": "1",
            "fields": fields,
        },
    )
    items = data.get("items", [])
    if not items:
        raise RuntimeError("Channel not found (or API key access issue).")
    uploads = (((items[0].get("contentDetails") or {}).get("relatedPlaylists") or {}).get("uploads"))
    if not uploads:
        raise RuntimeError("Uploads playlist id not found.")
    return uploads


# ----------------------------
# Uploads playlist -> video list
# ----------------------------
@dataclass
class VideoRef:
    video_id: str
    published_ts: Optional[int]  # upload date (playlist item snippet.publishedAt)


def iter_playlist_videos(
    yt: YouTubeClient,
    playlist_id: str,
) -> Iterator[VideoRef]:
    """
    playlistItems.list 기반: playlist 안의 videoId를 순회한다.
    VideoRef.published_ts 는 'playlist에 추가된 시각(snippet.publishedAt)' 기준.
    """
    token: Optional[str] = None
    page_size = 50
    fields = "nextPageToken,items(snippet(publishedAt),contentDetails(videoId))"

    while True:
        params = {
            "part": "snippet,contentDetails",
            "playlistId": playlist_id,
            "maxResults": str(page_size),
            "fields": fields,
        }
        if token:
            params["pageToken"] = token

        data = yt.request("playlistItems", params)
        for it in data.get("items", []):
            sn = it.get("snippet") or {}
            cd = it.get("contentDetails") or {}
            vid = cd.get("videoId")
            if not vid:
                continue
            pts = iso_to_epoch_seconds(sn.get("publishedAt"))
            yield VideoRef(video_id=str(vid), published_ts=pts)

        token = data.get("nextPageToken")
        if not token:
            break


# ----------------------------
# Per-video: video info + comments
# ----------------------------
def get_video_info(yt: YouTubeClient, video_id: str) -> Dict:
    fields = "items(id,snippet(title,channelId,channelTitle,publishedAt))"
    data = yt.request(
        "videos",
        {
            "part": "snippet",
            "id": video_id,
            "maxResults": "1",
            "fields": fields,
        },
    )
    items = data.get("items", [])
    if not items:
        raise RuntimeError(f"Video not found: {video_id}")

    it = items[0]
    sn = it.get("snippet") or {}
    title = sn.get("title") or ""
    published_ts = iso_to_epoch_seconds(sn.get("publishedAt"))

    return {
        "_type": "video_info",
        "video_id": video_id,
        "title": title,
        "channel_id": sn.get("channelId"),
        "channel_title": sn.get("channelTitle"),
        "published_ts": published_ts,
        "fetched_ts": now_epoch_seconds(),
    }


class JsonlBatchWriter:
    def __init__(self, out_path: str, batch_size: int = 2000) -> None:
        os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
        self.f = open(out_path, "w", encoding="utf-8")
        self.buf: List[str] = []
        self.batch_size = batch_size

    def write_obj(self, obj: Dict) -> None:
        self.buf.append(json.dumps(obj, ensure_ascii=False))
        if len(self.buf) >= self.batch_size:
            self.flush()

    def flush(self) -> None:
        if not self.buf:
            return
        self.f.write("\n".join(self.buf) + "\n")
        self.buf.clear()

    def close(self) -> None:
        try:
            self.flush()
        finally:
            try:
                self.f.close()
            except Exception:
                pass


# ----------------------------
# Download list (video-level resume + retry failed)
# ----------------------------
def load_download_status(path: str) -> Dict[str, str]:
    """
    Read download_list JSONL and return last-known status map: video_id -> status
    Status values: "done" | "fail"

    Missing file => empty dict.
    Corrupt lines are ignored (best-effort).
    """
    st: Dict[str, str] = {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                except Exception:
                    continue
                if not isinstance(obj, dict):
                    continue
                vid = obj.get("video_id")
                status = obj.get("status")
                if isinstance(vid, str) and vid and status in ("done", "fail"):
                    st[vid] = status  # last line wins
    except FileNotFoundError:
        return {}
    except Exception:
        # Fail open: do not block downloads because of a bad list file
        return st
    return st


def append_download_list(
    path: str,
    *,
    video_id: str,
    saved_path: Optional[str],
    status: str = "done",
    error: Optional[str] = None,
) -> None:
    """
    Append a single JSON line to download_list.
    This is append-only to keep it robust across crashes.
    """
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    rec: Dict[str, object] = {
        "video_id": video_id,
        "status": status,
        "saved_path": saved_path,
        "fetched_ts": now_epoch_seconds(),
    }
    if error:
        rec["error"] = str(error)[:500]
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def normalize_comment(snippet: Dict, *, cid: str, parent: Optional[str], video_id: str) -> Dict:
    aci = snippet.get("authorChannelId")
    author_channel_id = aci.get("value") if isinstance(aci, dict) else None

    obj = {
        "_type": "comment",
        "comment_id": cid,
        "video_id": video_id,
        "parent_id": parent,
        "author": snippet.get("authorDisplayName"),
        "author_channel_id": author_channel_id,
        "ts": iso_to_epoch_seconds(snippet.get("publishedAt")),
        "like": snippet.get("likeCount"),
        "text": snippet.get("textOriginal"),
    }

    purl = snippet.get("authorProfileImageUrl")
    if purl:
        obj["author_profile_image_url"] = purl

    return obj


def iter_comment_threads(
    yt: YouTubeClient,
    video_id: str,
    per_video_max_pages: int,
) -> Iterator[List[Dict]]:
    token: Optional[str] = None
    page = 0
    page_size = 100

    fields = (
        "nextPageToken,"
        "items(snippet("
        "totalReplyCount,"
        "topLevelComment(id,snippet("
        "authorDisplayName,authorChannelId,authorProfileImageUrl,"
        "publishedAt,likeCount,textOriginal"
        "))))"
    )

    while True:
        if per_video_max_pages > 0 and page >= per_video_max_pages:
            break

        params = {
            "part": "snippet",
            "videoId": video_id,
            "maxResults": str(page_size),
            "order": "time",
            "textFormat": "plainText",
            "fields": fields,
        }
        if token:
            params["pageToken"] = token

        data = yt.request("commentThreads", params)
        page += 1
        yield data.get("items", [])

        token = data.get("nextPageToken")
        if not token:
            break


def iter_replies(yt: YouTubeClient, parent_id: str) -> Iterator[Dict]:
    token: Optional[str] = None
    page_size = 100

    fields = (
        "nextPageToken,"
        "items(id,snippet("
        "authorDisplayName,authorChannelId,authorProfileImageUrl,"
        "publishedAt,likeCount,textOriginal"
        "))"
    )

    while True:
        params = {
            "part": "snippet",
            "parentId": parent_id,
            "maxResults": str(page_size),
            "textFormat": "plainText",
            "fields": fields,
        }
        if token:
            params["pageToken"] = token

        data = yt.request("comments", params)
        for item in data.get("items", []):
            yield item

        token = data.get("nextPageToken")
        if not token:
            break


def collect_video_comments(
    yt: YouTubeClient,
    video_id: str,
    out_dir: str,
    *,
    include_replies: bool,
    workers: int,
    write_batch: int,
    per_video_max_pages: int,
    resume: bool,
) -> Tuple[str, bool]:
    """
    Collect one video -> JSONL file.
    Returns (out_path, skipped_by_resume).
    """
    video_info = get_video_info(yt, video_id)
    title = video_info.get("title") or "untitled"
    out_path = unique_output_path(out_dir, title, ".comments.jsonl", video_id)

    if resume and os.path.exists(out_path) and os.path.getsize(out_path) > 0:
        return out_path, True

    writer = JsonlBatchWriter(out_path, batch_size=write_batch)
    writer.write_obj(video_info)
    written = 1

    def fetch_replies(parent_id: str) -> List[Dict]:
        out: List[Dict] = []
        for r in iter_replies(yt, parent_id):
            rid = r.get("id")
            rs = r.get("snippet") or {}
            if rid and rs:
                out.append(normalize_comment(rs, cid=rid, parent=parent_id, video_id=video_id))
        return out

    reply_futures: List[Future] = []

    try:
        with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
            for items in iter_comment_threads(yt, video_id, per_video_max_pages=per_video_max_pages):
                for thread in items:
                    sn = thread.get("snippet") or {}
                    top = sn.get("topLevelComment") or {}
                    tid = top.get("id")
                    tsn = top.get("snippet") or {}
                    if not tid or not tsn:
                        continue

                    writer.write_obj(normalize_comment(tsn, cid=tid, parent=None, video_id=video_id))
                    written += 1

                    if include_replies:
                        rc = sn.get("totalReplyCount") or 0
                        try:
                            rc_int = int(str(rc).strip())
                        except Exception:
                            rc_int = 0

                        if rc_int > 0:
                            reply_futures.append(pool.submit(fetch_replies, tid))

                # harvest done futures to keep memory bounded
                if include_replies and len(reply_futures) >= max(8, workers * 4):
                    still: List[Future] = []
                    for fut in reply_futures:
                        if fut.done():
                            reps = fut.result()
                            for obj in reps:
                                writer.write_obj(obj)
                                written += 1
                        else:
                            still.append(fut)
                    reply_futures = still

            # finish remaining replies
            if include_replies:
                for fut in as_completed(reply_futures):
                    reps = fut.result()
                    for obj in reps:
                        writer.write_obj(obj)
                        written += 1

    finally:
        writer.close()

    return out_path, False


# ----------------------------
# Main: channel runner
# ----------------------------
def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Collect comments for a channel (uploads playlist based).")
    p.add_argument("--channel-id", default=None, help="Channel ID (UC...)")
    p.add_argument(
        "--playlist-id",
        action="append",
        default=[],
        help="추가로 수집할 playlistId (여러 번 지정 가능). 예: --playlist-id PLxxxx --playlist-id PLyyyy",
    )

    p.add_argument("--out-dir", default="./data", help="Output directory (default: ./data)")

    p.add_argument(
        "--download-list",
        default=None,
        help="Video-level resume list (JSONL). Default: <out-dir>/download_list.jsonl",
    )
    p.add_argument("--no-download-list", action="store_true", help="Disable download_list check/recording")
    p.add_argument("--retry-failed", action="store_true", help="Retry only videos whose last status is 'fail'")

    p.add_argument("--from", dest="from_ymd", default=None, help="YYYY-MM-DD (video upload date >= from)")
    p.add_argument("--to", dest="to_ymd", default=None, help="YYYY-MM-DD (video upload date <= to)")
    p.add_argument("--max-videos", type=int, default=0, help="Limit to newest N videos after filtering (0=all)")

    p.add_argument("--per-video-max-pages", type=int, default=0, help="Limit commentThreads pages per video (0=all)")
    p.add_argument("--no-replies", action="store_true", help="Skip replies")

    p.add_argument("--workers", type=int, default=8, help="Reply fetch concurrency per video (default: 8)")
    p.add_argument("--write-batch", type=int, default=2000, help="JSONL write batch size (default: 2000)")
    p.add_argument("--resume", action="store_true", help="Skip videos if output file already exists")
    return p.parse_args()


def main() -> int:
    api_key = os.environ.get("YOUTUBE_API_KEY")
    if not api_key:
        print("ERROR: YOUTUBE_API_KEY not set", file=sys.stderr)
        return 2

    args = parse_args()
    yt = YouTubeClient(api_key=api_key)

    # download_list: prevent re-downloading the same video's comments across runs
    download_list_path = args.download_list or os.path.join(args.out_dir, "download_list.jsonl")
    status_map: Dict[str, str] = {}
    if not args.no_download_list:
        status_map = load_download_status(download_list_path)

    # date filter (playlistItem.snippet.publishedAt 기준)
    from_ts = date_ymd_to_epoch_start(args.from_ymd) if args.from_ymd else None
    to_ts = date_ymd_to_epoch_end(args.to_ymd) if args.to_ymd else None

    # 1) sources: uploads (optional) + extra playlists (optional)
    playlist_sources: List[str] = []
    uploads_id: Optional[str] = None

    if args.channel_id:
        try:
            uploads_id = get_uploads_playlist_id(yt, args.channel_id)
            playlist_sources.append(uploads_id)
        except Exception as e:
            print(f"ERROR: failed to get uploads playlist: {e}", file=sys.stderr)
            return 1

    for pid in (args.playlist_id or []):
        if pid and pid not in playlist_sources:
            playlist_sources.append(pid)

    if not playlist_sources:
        print("ERROR: either --channel-id or --playlist-id is required")
        return 2

    # 2) gather video_ids, dedup
    vids_map: Dict[str, VideoRef] = {}  # video_id -> VideoRef (first-seen wins)
    try:
        for plid in playlist_sources:
            for vr in iter_playlist_videos(yt, plid):
                # date filter (playlist-added date)
                if vr.published_ts is not None:
                    if from_ts is not None and vr.published_ts < from_ts:
                        # uploads playlist is typically newest->oldest => break for efficiency
                        if uploads_id and plid == uploads_id:
                            break
                        # other playlists: ordering not guaranteed => continue safely
                        continue

                    if to_ts is not None and vr.published_ts > to_ts:
                        continue

                # dedup by video_id
                if vr.video_id not in vids_map:
                    vids_map[vr.video_id] = vr

    except Exception as e:
        print(f"ERROR: failed to list playlist videos: {e}", file=sys.stderr)
        return 1

    vids: List[VideoRef] = list(vids_map.values())

    # 3) apply max-videos cap
    if args.max_videos and args.max_videos > 0:
        vids = vids[: args.max_videos]

    total = len(vids)
    if total == 0:
        print("No videos matched the filters.")
        return 0

    include_replies = not args.no_replies

    ok = 0
    skipped = 0
    failed = 0
    start_time = time.time()

    # 4) per-video collection loop
    for idx, vr in enumerate(vids, 1):
        line = f"[{idx}/{total}] video_id={vr.video_id}  ok={ok} skip={skipped} fail={failed}"
        print_progress_line(line)

        # download_list gating
        if not args.no_download_list:
            st = status_map.get(vr.video_id)
            if args.retry_failed:
                # retry only last-known failed videos
                if st != "fail":
                    skipped += 1
                    continue
            else:
                # normal mode: skip already-done
                if st == "done":
                    skipped += 1
                    continue

        try:
            out_path, skipped_by_resume = collect_video_comments(
                yt,
                vr.video_id,
                args.out_dir,
                include_replies=include_replies,
                workers=max(1, args.workers),
                write_batch=max(100, args.write_batch),
                per_video_max_pages=max(0, args.per_video_max_pages),
                resume=bool(args.resume),
            )

            if skipped_by_resume:
                skipped += 1
                # Even if we skipped due to existing file, record as done (so title change won't cause re-download)
                if not args.no_download_list and status_map.get(vr.video_id) != "done":
                    append_download_list(download_list_path, video_id=vr.video_id, saved_path=out_path, status="done")
                    status_map[vr.video_id] = "done"
            else:
                ok += 1
                if not args.no_download_list:
                    append_download_list(download_list_path, video_id=vr.video_id, saved_path=out_path, status="done")
                    status_map[vr.video_id] = "done"

        except Exception as e:
            failed += 1
            sys.stdout.write("\n")
            sys.stdout.flush()
            print(f"ERROR: video {vr.video_id} failed: {e}", file=sys.stderr)
            if not args.no_download_list:
                append_download_list(download_list_path, video_id=vr.video_id, saved_path=None, status="fail", error=str(e))
                status_map[vr.video_id] = "fail"

    elapsed = int(time.time() - start_time)
    sys.stdout.write("\n")
    print(f"Done. ok={ok} skipped={skipped} failed={failed} elapsed={elapsed}s out_dir={args.out_dir}")

    return 0 if failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
