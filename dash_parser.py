"""DASH VOD MPD manifest parser.

Adapted from https://github.com/egunda/dash-extract (dash-extract.py)
with deduplication, SegmentTimeline r=-1 handling, ceil for fixed-duration
segments, and GCS object path mirroring.
"""

from __future__ import annotations

import csv
import math
import posixpath
import re
from dataclasses import dataclass, field
from typing import Callable, List, Optional, Tuple
from urllib.parse import unquote, urljoin, urlparse
from xml.etree import ElementTree as ET

import requests
import urllib3

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

NS = "urn:mpeg:dash:schema:mpd:2011"

_RE_ISO_DUR = re.compile(
    r"P(?:(\d+)Y)?(?:(\d+)M)?(?:(\d+)D)?"
    r"(?:T(?:(\d+)H)?(?:(\d+)M)?(?:([\d.]+)S)?)?"
)
_RE_NUM_PAD = re.compile(r"\$Number%0(\d+)d\$")
_RE_TIME_PAD = re.compile(r"\$Time%0(\d+)d\$")
_RE_TEMPLATE_TOKEN = re.compile(
    r"\$(Number(?:%0(\d+)d)?|Time(?:%0(\d+)d)?)\$"
)
_MEDIA_EXTS = (
    ".mpd",
    ".m4s",
    ".mp4",
    ".m4a",
    ".m4v",
    ".cmfv",
    ".cmfa",
    ".cmft",
    ".vtt",
    ".ttml",
    ".xml",
    ".ts",
    ".m3u8",
)


@dataclass
class ParseResult:
  mpd_url: str
  urls: List[str] = field(default_factory=list)
  warnings: List[str] = field(default_factory=list)
  error: Optional[str] = None


def Q(tag: str) -> str:
  """Clark-notation qualified tag: {urn:mpeg:dash:schema:mpd:2011}Tag."""
  return f"{{{NS}}}{tag}"


def find(el: ET.Element, tag: str) -> Optional[ET.Element]:
  """Find a child element by tag, handling namespaced and bare MPDs."""
  r = el.find(Q(tag))
  if r is not None:
    return r
  return el.find(tag)


def findall(el: ET.Element, tag: str) -> List[ET.Element]:
  """Find all child elements by tag, handling namespaced and bare MPDs."""
  r = el.findall(Q(tag))
  if r:
    return r
  return el.findall(tag)


def get_base_url(element: ET.Element, parent_base_url: str) -> str:
  """Extract <BaseURL> text from element and resolve against parent."""
  burl_el = find(element, "BaseURL")
  if burl_el is not None and burl_el.text and burl_el.text.strip():
    href = burl_el.text.strip()
    if href.startswith("http://") or href.startswith("https://"):
      return href
    return urljoin(parent_base_url, href)
  return parent_base_url


def resolve(base: str, path: Optional[str]) -> str:
  """Resolve a segment path against a base URL."""
  if not path:
    return base
  if path.startswith("http://") or path.startswith("https://"):
    return path
  return urljoin(base, path)


def _compile_media_template(
    template: str,
    rep_id: str,
    bandwidth: str,
) -> Callable[[int, Optional[int]], str]:
  """Pre-compile a DASH SegmentTemplate pattern for fast per-segment expansion."""
  s = template.replace("$$", "\x00DOLLAR\x00")
  s = s.replace("$RepresentationID$", str(rep_id))
  s = s.replace("$Bandwidth$", str(bandwidth))

  matches = list(_RE_TEMPLATE_TOKEN.finditer(s))
  if not matches:
    static_val = s.replace("\x00DOLLAR\x00", "$")
    return lambda _number, _time=None: static_val

  # Fast path for the most common single-token templates (zero regex in loop)
  if len(matches) == 1:
    m = matches[0]
    prefix = s[: m.start()].replace("\x00DOLLAR\x00", "$")
    suffix = s[m.end() :].replace("\x00DOLLAR\x00", "$")
    tok = m.group(1)
    if tok.startswith("Number"):
      w_str = m.group(2)
      if w_str is not None:
        w = int(w_str)
        return lambda number, _time=None: f"{prefix}{str(number).zfill(w)}{suffix}"
      return lambda number, _time=None: f"{prefix}{number}{suffix}"
    else:
      w_str = m.group(3)
      if w_str is not None:
        w = int(w_str)
        return (
            lambda _number, time=None: (
                f"{prefix}{str(time).zfill(w)}{suffix}"
                if time is not None
                else f"{prefix}$Time%0{w_str}d${suffix}"
            )
        )
      return (
          lambda _number, time=None: (
              f"{prefix}{time}{suffix}"
              if time is not None
              else f"{prefix}$Time${suffix}"
          )
      )

  # General multi-token compiled expander
  parts: List[Tuple[str, Optional[int], str]] = []
  pos = 0
  for m in matches:
    if m.start() > pos:
      parts.append(("lit", None, s[pos : m.start()].replace("\x00DOLLAR\x00", "$")))
    tok = m.group(1)
    if tok.startswith("Number"):
      w_str = m.group(2)
      parts.append(("num", int(w_str) if w_str is not None else None, ""))
    else:
      w_str = m.group(3)
      parts.append(("time", int(w_str) if w_str is not None else None, m.group(0)))
    pos = m.end()
  if pos < len(s):
    parts.append(("lit", None, s[pos:].replace("\x00DOLLAR\x00", "$")))

  def _render(number: int, time: Optional[int] = None) -> str:
    out_chunks: List[str] = []
    for kind, width, raw in parts:
      if kind == "lit":
        out_chunks.append(raw)
      elif kind == "num":
        out_chunks.append(str(number).zfill(width) if width is not None else str(number))
      else:
        if time is None:
          out_chunks.append(raw)
        elif width is not None:
          out_chunks.append(str(time).zfill(width))
        else:
          out_chunks.append(str(time))
    return "".join(out_chunks)

  return _render


def _make_resolver(base_url: str) -> Callable[[Optional[str]], str]:
  """Build a fast segment URL resolver anchored at `base_url`."""
  scheme_end = base_url.find("://")
  last_slash = base_url.rfind("/")
  if (
      scheme_end != -1
      and last_slash >= scheme_end + 3
      and "?" not in base_url
      and "#" not in base_url
  ):
    base_dir: Optional[str] = base_url[: last_slash + 1]
  else:
    base_dir = None

  def _resolve(path: Optional[str]) -> str:
    if not path:
      return base_url
    if path.startswith("http://") or path.startswith("https://"):
      return path
    if (
        base_dir is not None
        and not path.startswith(("/", "."))
        and ".." not in path
        and "?" not in path
        and "#" not in path
        and ":" not in path
        and "//" not in path
        and "/./" not in path
    ):
      return base_dir + path
    return urljoin(base_url, path)

  return _resolve


def expand(
    template: str,
    rep_id: str,
    bandwidth: str,
    number: int,
    time: Optional[int] = None,
) -> str:
  """Expand DASH SegmentTemplate identifier tokens."""
  s = template
  s = s.replace("$$", "\x00DOLLAR\x00")
  s = s.replace("$RepresentationID$", str(rep_id))
  s = s.replace("$Bandwidth$", str(bandwidth))
  # Zero-padded number: $Number%05d$
  s = _RE_NUM_PAD.sub(
      lambda m: str(number).zfill(int(m.group(1))), s
  )
  s = s.replace("$Number$", str(number))
  if time is not None:
    s = _RE_TIME_PAD.sub(
        lambda m: str(time).zfill(int(m.group(1))), s
    )
    s = s.replace("$Time$", str(time))
  return s.replace("\x00DOLLAR\x00", "$")


def parse_iso8601_duration(s: Optional[str]) -> Optional[float]:
  """Convert ISO 8601 duration (PT0H9M54.00S, PT3600S, etc.) to seconds."""
  if not s:
    return None
  m = _RE_ISO_DUR.match(s.strip())
  if not m:
    return None
  y, mo, d, h, mi, sec = (float(v or 0) for v in m.groups())
  return y * 365 * 86400 + mo * 30 * 86400 + d * 86400 + h * 3600 + mi * 60 + sec


def process_segment_template(
    st: ET.Element,
    rep_id: str,
    bw: str,
    base_url: str,
    period_dur_sec: Optional[float],
    out: List[str],
    warnings: List[str],
) -> None:
  """Extract all segment URLs from a SegmentTemplate element."""
  timescale = float(st.get("timescale") or 1)
  init = st.get("initialization")
  media = st.get("media")
  start = int(st.get("startNumber") or 1)
  dur_ticks = st.get("duration")
  resolve_fast = _make_resolver(base_url)

  # Initialization segment
  if init is not None:
    out.append(resolve_fast(expand(init, rep_id, bw, 0)))

  # SegmentTimeline — explicit segment list with timing
  tl = find(st, "SegmentTimeline")
  if tl is not None and media is not None:
    render_media = _compile_media_template(media, rep_id, bw)
    t, number = 0, start
    s_elements = findall(tl, "S")
    for idx, s_el in enumerate(s_elements):
      t_attr = s_el.get("t")
      if t_attr is not None:
        t = int(t_attr)
      d = int(s_el.get("d") or 0)
      repeat = int(s_el.get("r") or 0)
      if repeat < 0:
        # ISO/IEC 23009-1: r=-1 means repeat until next S@t or end of period
        next_t: Optional[int] = None
        if idx + 1 < len(s_elements) and s_elements[idx + 1].get("t") is not None:
          next_t = int(s_elements[idx + 1].get("t"))  # type: ignore[arg-type]
        elif period_dur_sec is not None and d > 0:
          next_t = int(round(period_dur_sec * timescale))
        if next_t is not None and d > 0 and next_t > t:
          count = max(1, math.ceil((next_t - t) / d))
          repeat = count - 1
        else:
          warnings.append(
              f"rep {rep_id}: SegmentTimeline r={repeat} could not determine"
              " repeat count; emitting 1 segment"
          )
          repeat = 0
      for _ in range(repeat + 1):
        out.append(resolve_fast(render_media(number, t)))
        t += d
        number += 1
    return

  # Fixed duration — compute segment count from period duration
  if dur_ticks is not None and media is not None:
    if period_dur_sec is not None:
      seg_dur_sec = float(dur_ticks) / timescale
      if seg_dur_sec > 0:
        render_media = _compile_media_template(media, rep_id, bw)
        # Use ceil so a trailing partial segment is not dropped
        n_segs = max(1, math.ceil(period_dur_sec / seg_dur_sec))
        for i in range(n_segs):
          out.append(resolve_fast(render_media(start + i, None)))
    else:
      warnings.append(
          f"rep {rep_id}: fixed-duration SegmentTemplate but no period"
          " duration found — segments skipped"
      )


def process_segment_list(
    sl: ET.Element, base_url: str, out: List[str]
) -> None:
  """Extract all segment URLs from a SegmentList element."""
  init_el = find(sl, "Initialization")
  if init_el is not None:
    src = init_el.get("sourceURL")
    if src:
      out.append(resolve(base_url, src))
  for seg_el in findall(sl, "SegmentURL"):
    media = seg_el.get("media")
    if media:
      out.append(resolve(base_url, media))


def parse_mpd_xml(
    mpd_url: str, xml_bytes: bytes
) -> Tuple[List[str], List[str]]:
  """Walk an MPD XML tree and return deduplicated (urls, warnings).

  Always includes `mpd_url` first, followed by all initialization segments,
  media segments, and BaseURL-only representations.
  """
  root = ET.fromstring(xml_bytes)
  raw_urls: List[str] = [mpd_url]
  warnings: List[str] = []

  mpd_base = get_base_url(root, mpd_url)
  mpd_dur = parse_iso8601_duration(root.get("mediaPresentationDuration"))

  for period in findall(root, "Period"):
    p_base = get_base_url(period, mpd_base)
    p_dur = parse_iso8601_duration(period.get("duration"))
    eff_dur = p_dur if p_dur is not None else mpd_dur

    for adapt in findall(period, "AdaptationSet"):
      a_base = get_base_url(adapt, p_base)
      a_st = find(adapt, "SegmentTemplate")
      a_sl = find(adapt, "SegmentList")

      for rep in findall(adapt, "Representation"):
        rep_id = rep.get("id", "")
        bw = rep.get("bandwidth", "0")
        r_base = get_base_url(rep, a_base)

        r_st = find(rep, "SegmentTemplate")
        r_sl = find(rep, "SegmentList")

        st = r_st if r_st is not None else a_st
        sl = r_sl if r_sl is not None else a_sl

        if st is not None:
          process_segment_template(
              st, rep_id, bw, r_base, eff_dur, raw_urls, warnings
          )
        elif sl is not None:
          process_segment_list(sl, r_base, raw_urls)
        elif r_base != a_base:
          raw_urls.append(r_base)

  # Deduplicate while preserving order
  seen = set()
  deduped: List[str] = []
  for u in raw_urls:
    if u not in seen:
      seen.add(u)
      deduped.append(u)

  return deduped, warnings


def fetch_and_parse_mpd(
    mpd_url: str,
    session: Optional[requests.Session] = None,
    verify_ssl: bool = False,
    timeout: int = 30,
) -> ParseResult:
  """Fetch an MPD manifest over HTTP(S) and extract all segment URLs."""
  client = session or requests
  try:
    response = client.get(mpd_url, verify=verify_ssl, timeout=timeout)
    response.raise_for_status()
  except Exception as exc:
    return ParseResult(mpd_url=mpd_url, error=f"Fetch error: {exc}")

  try:
    urls, warnings = parse_mpd_xml(mpd_url, response.content)
  except ET.ParseError as exc:
    return ParseResult(mpd_url=mpd_url, error=f"XML parse error: {exc}")
  except Exception as exc:
    return ParseResult(mpd_url=mpd_url, error=f"Parse error: {exc}")

  return ParseResult(mpd_url=mpd_url, urls=urls, warnings=warnings)


def url_to_gcs_object_path(url: str, gcs_prefix: str = "") -> str:
  """Mirror a URL's path into a clean GCS object path.

  Example:
    https://cdn.example.com/vod/movie1/video/chunk-00001.m4s
    with prefix 'archive/2026' -> 'archive/2026/vod/movie1/video/chunk-00001.m4s'
  """
  parsed = urlparse(url)
  raw_path = unquote(parsed.path or "")
  norm_path = posixpath.normpath(raw_path).lstrip("/")
  if norm_path in ("", "."):
    norm_path = "index.mpd"
  # Prevent path traversal components
  parts = [p for p in norm_path.split("/") if p and p not in (".", "..")]
  clean_rel = "/".join(parts)

  prefix = (gcs_prefix or "").strip().strip("/")
  if prefix:
    return f"{prefix}/{clean_rel}"
  return clean_rel


def urls_to_gcs_object_paths(
    urls: List[str], gcs_prefix: str = ""
) -> List[Tuple[str, str]]:
  """Fast batch conversion from URLs to (url, gcs_object_path) pairs."""
  clean_prefix = (gcs_prefix or "").strip().strip("/")
  prefix_slash = f"{clean_prefix}/" if clean_prefix else ""
  out: List[Tuple[str, str]] = []
  for u in urls:
    if "%" not in u and "?" not in u and "#" not in u and ".." not in u:
      scheme_idx = u.find("://")
      if scheme_idx != -1:
        path_start = u.find("/", scheme_idx + 3)
        if path_start != -1:
          raw_rel = u[path_start + 1 :]
          if (
              raw_rel
              and raw_rel != "."
              and "//" not in raw_rel
              and "/./" not in raw_rel
              and not raw_rel.endswith(("/", "/."))
          ):
            out.append((u, f"{prefix_slash}{raw_rel}" if prefix_slash else raw_rel))
            continue
    out.append((u, url_to_gcs_object_path(u, clean_prefix)))
  return out


def parse_input_url_list(text: str) -> List[str]:
  """Parse pasted or uploaded text into a deduplicated list of URLs.

  Skips blank lines, comments (#), and bulk-transfer header lines such as
  'TsvHttpData-1.0'. Supports TSV, whitespace-delimited, and CSV rows.
  """
  urls: List[str] = []
  seen = set()
  for raw_line in text.splitlines():
    line = raw_line.strip()
    if not line or line.startswith("#"):
      continue
    if "tsvhttpdata-1.0" in line.lower():
      continue
    # Support CSV/TSV lines where URL might be first column
    if "," in line and not line.startswith(("http://", "https://", '"http', "'http")):
      continue
    if line.startswith(('"http://', '"https://', "'http://", "'https://")) and "," in line:
      try:
        row = next(csv.reader([line]))
        token = row[0].strip().strip('"').strip("'") if row else ""
      except Exception:
        token = line.split()[0].strip().strip('"').strip("'")
    else:
      token = line.split()[0].strip().strip('"').strip("'")
      if "," in token and token.startswith(("http://", "https://")):
        parts = token.split(",")
        first = parts[0]
        if first.startswith(("http://", "https://")) and (
            first.lower().endswith(_MEDIA_EXTS)
            or (
                len(parts) >= 2
                and (parts[1].isdigit() or parts[1] == "" or parts[1].endswith("=="))
            )
        ):
          token = first
    if token.startswith("http://") or token.startswith("https://"):
      if token not in seen:
        seen.add(token)
        urls.append(token)
  return urls
