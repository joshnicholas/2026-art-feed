import unicodedata
import requests
import numpy as np
import pandas as pd
from datetime import datetime, timezone
from email.utils import format_datetime
from pathlib import Path
from urllib.parse import quote_plus
from xml.etree.ElementTree import Element, SubElement, tostring
from xml.dom.minidom import parseString

FEEDS_DIR = Path('feeds')
PARQUET_PATH = Path('input/wikipedia_artists.parquet')
SEEN_PATH = Path('input/wikipedia_artists_seen.csv')
MEDIAWIKI_API = 'https://en.wikipedia.org/w/api.php'
# Static snapshot of WikiArt's artist directory (slug -> id) that archive/downloader.py
# also relies on via the wikiartcrawler package - fetched directly here instead of
# depending on that package, since it isn't published on PyPI for CI to install.
WIKIART_ARTISTS_URL = 'https://raw.githubusercontent.com/asahi417/wikiart-crawler/master/assets/artists.json'
USER_AGENT = 'art-feed-wikipedia-daily/1.0'

# Artists born 1850 or later, and watercolourists, are each more likely to be picked.
BORN_AFTER_1850_BOOST = 2
WATERCOLOURIST_BOOST = 3

MAX_WORD_COUNT = 1000  # full articles can run to several thousand words; cut long ones short


def load_seen_qids() -> set:
    if not SEEN_PATH.exists():
        return set()
    return set(pd.read_csv(SEEN_PATH)['qid'])


def record_seen(picks: list[dict]):
    new_rows = pd.DataFrame([{
        'qid': p['qid'],
        'title': p['title'],
        'shown_on': datetime.now(timezone.utc).date().isoformat(),
    } for p in picks])
    if SEEN_PATH.exists():
        new_rows = pd.concat([pd.read_csv(SEEN_PATH), new_rows], ignore_index=True)
    new_rows.to_csv(SEEN_PATH, index=False)


def pick_artists(sample_size: int = 1) -> list[dict]:
    df = pd.read_parquet(PARQUET_PATH)
    df = df[~df['qid'].isin(load_seen_qids())]
    weights = (
        np.where(df['birth_year'] >= 1850, BORN_AFTER_1850_BOOST, 1)
        * np.where(df['watercolourist'], WATERCOLOURIST_BOOST, 1)
    )
    picks = df.sample(n=min(sample_size, len(df)), weights=weights)
    print(picks)
    return picks.to_dict(orient='records')


def fetch_article(title: str) -> dict:
    response = requests.get(
        MEDIAWIKI_API,
        params={
            'action': 'query',
            'prop': 'extracts|pageimages|info',
            'explaintext': 1,
            'piprop': 'original',
            'inprop': 'url',
            'redirects': 1,
            'titles': title,
            'format': 'json',
        },
        headers={'User-Agent': USER_AGENT},
        timeout=30,
    )
    response.raise_for_status()
    page = next(iter(response.json()['query']['pages'].values()))
    return {
        'title': page['title'],
        'url': page['fullurl'],
        'extract': page.get('extract', ''),
        'image_url': page.get('original', {}).get('source'),
    }


def wikiart_slug(name: str) -> str:
    """Same normalization archive/downloader.py uses to build WikiArt URL slugs."""
    s = unicodedata.normalize('NFD', name)
    s = ''.join(c for c in s if unicodedata.category(c) != 'Mn')
    return s.strip().lower().replace(' ', '-')


def load_wikiart_slugs() -> set:
    response = requests.get(WIKIART_ARTISTS_URL, headers={'User-Agent': USER_AGENT}, timeout=30)
    response.raise_for_status()
    return set(response.json().keys())


def find_wikiart_url(name: str, wikiart_slugs: set) -> str | None:
    """Only an exact slug match counts - a fuzzy match risks linking to the wrong
    artist, which is worse than not linking at all."""
    slug = wikiart_slug(name)
    if slug in wikiart_slugs:
        return f'https://www.wikiart.org/en/{slug}'
    return None


def truncate_to_word_count(text: str, max_words: int) -> tuple[str, bool]:
    words = text.split(' ')
    if len(words) <= max_words:
        return text, False
    return ' '.join(words[:max_words]) + '…', True


def extract_to_html(extract: str) -> str:
    """Plain-text article extract -> simple paragraph/heading HTML, matching the
    <p>/<strong> style generate_feed.py already uses for painting descriptions.
    A section heading line (== Heading ==) can share a block with the paragraph
    that follows it, so headings are split out line by line rather than per-block."""
    html_parts = []
    for block in extract.split('\n\n'):
        block = block.strip()
        if not block:
            continue
        lines = block.split('\n')
        body_lines = []
        for line in lines:
            line = line.strip()
            if line.startswith('==') and line.endswith('=='):
                if body_lines:
                    html_parts.append(f'<p>{" ".join(body_lines)}</p>')
                    body_lines = []
                heading = line.strip('= ').strip()
                html_parts.append(f'<p><strong>{heading}</strong></p>')
            elif line:
                body_lines.append(line)
        if body_lines:
            html_parts.append(f'<p>{" ".join(body_lines)}</p>')
    return '\n'.join(html_parts)


def build_feed(
    name: str,
    title: str = 'Random Wikipedia Artist',
    link: str = 'https://en.wikipedia.org',
    description: str = 'A random English Wikipedia artist biography, weighted toward watercolourists and artists born since 1850',
    sample_size: int = 1,
):
    picks = pick_artists(sample_size)
    wikiart_slugs = load_wikiart_slugs()
    now = format_datetime(datetime.now(timezone.utc))

    rss = Element('rss', {
        'version': '2.0',
        'xmlns:media': 'http://search.yahoo.com/mrss/',
    })
    channel = SubElement(rss, 'channel')

    SubElement(channel, 'title').text = title
    SubElement(channel, 'link').text = link
    SubElement(channel, 'description').text = description
    SubElement(channel, 'lastBuildDate').text = now
    SubElement(channel, 'language').text = 'en'

    for row in picks:
        article = fetch_article(row['title'])

        item = SubElement(channel, 'item')
        SubElement(item, 'title').text = article['title']
        SubElement(item, 'link').text = article['url']
        SubElement(item, 'guid', {'isPermaLink': 'true'}).text = article['url']
        SubElement(item, 'pubDate').text = now

        kagi_url = f'https://kagi.com/search?q={quote_plus(article["title"] + ", artist")}'
        links_html = f'<p><a href="{kagi_url}">Search for {article["title"]} on Kagi</a></p>'

        wikiart_url = find_wikiart_url(article['title'], wikiart_slugs)
        if wikiart_url:
            links_html += f'\n<p><a href="{wikiart_url}">View {article["title"]} on WikiArt</a></p>'

        extract, truncated = truncate_to_word_count(article['extract'], MAX_WORD_COUNT)
        body_html = extract_to_html(extract)
        if truncated:
            body_html += f'\n<p><a href="{article["url"]}">Continue reading on Wikipedia</a></p>'

        body_html = f'{links_html}\n{body_html}'
        if article['image_url']:
            body_html = f'<img src="{article["image_url"]}" alt="{article["title"]}" style="max-width:100%;" />\n{body_html}'
        SubElement(item, 'description').text = body_html

        if article['image_url']:
            SubElement(item, 'media:content', {
                'url': article['image_url'],
                'medium': 'image',
            })

    xml_bytes = tostring(rss, encoding='unicode')
    pretty = parseString(xml_bytes).toprettyxml(indent='  ')
    lines = pretty.split('\n')
    if lines[0].startswith('<?xml'):
        lines[0] = '<?xml version="1.0" encoding="UTF-8"?>'
    output = '\n'.join(lines)

    FEEDS_DIR.mkdir(exist_ok=True)
    output_path = FEEDS_DIR / f'{name}.xml'
    output_path.write_text(output, encoding='utf-8')
    print(f'Feed written to {output_path} with {len(picks)} items')

    record_seen(picks)


build_feed(name='daily-artist')
