import time
import requests
import pandas as pd
from pathlib import Path

SPARQL_ENDPOINT = 'https://query.wikidata.org/sparql'
MEDIAWIKI_API = 'https://en.wikipedia.org/w/api.php'
USER_AGENT = 'art-feed-wikipedia-snapshot/1.0'

PAINTER_QID = 'Q1028181'          # painter (occupation)
WATERCOLOURIST_QID = 'Q10373653'  # watercolorist, a subclass of painter
DRAUGHTSPERSON_QID = 'Q15296811'  # draughtsperson/drawer (occupation)
# Draughtsperson is used as an exact match, not expanded to its subclasses like
# painter is - its subclass tree is dominated by illustrator/comics-artist/mangaka
# (tens of thousands of modern pop-culture artists), which would swamp the
# fine-art feel of the rest of this feed.

MIN_ARTICLE_LENGTH_BYTES = 4000  # wikitext length below this is treated as a stub

OUTPUT_PATH = Path('input/wikipedia_artists.parquet')


def sparql(query: str) -> list[dict]:
    response = requests.get(
        SPARQL_ENDPOINT,
        params={'query': query, 'format': 'json'},
        headers={'User-Agent': USER_AGENT},
        timeout=90,
    )
    response.raise_for_status()
    return response.json()['results']['bindings']


def subclass_closure(qid: str) -> list[str]:
    """Every occupation item that is wd:qid itself, or a subclass of it."""
    rows = sparql(f'SELECT DISTINCT ?occ WHERE {{ ?occ wdt:P279* wd:{qid} . }}')
    return [row['occ']['value'].rsplit('/', 1)[-1] for row in rows]


def fetch_artists(occupation_qids: list[str], birth_year_filter: str) -> pd.DataFrame:
    """One SPARQL call per birth-year bucket. A single query covering every
    birth year times out on the public endpoint at this population size -
    splitting by bucket keeps each call well inside the time limit."""
    values_clause = ' '.join(f'wd:{qid}' for qid in occupation_qids)
    query = f'''
    SELECT ?person ?occ ?dob ?title WHERE {{
      VALUES ?occ {{ {values_clause} }}
      ?person wdt:P106 ?occ;
              wdt:P569 ?dob.
      FILTER({birth_year_filter})
      ?article schema:about ?person;
               schema:isPartOf <https://en.wikipedia.org/>;
               schema:name ?title.
    }}
    '''
    rows = sparql(query)
    return pd.DataFrame([{
        'qid': row['person']['value'].rsplit('/', 1)[-1],
        'occ': row['occ']['value'].rsplit('/', 1)[-1],
        'birth_year': int(row['dob']['value'][:4]),
        'title': row['title']['value'],
    } for row in rows])


def fetch_article_lengths(titles: list[str]) -> dict:
    """Wikitext byte length per title, batched 50 at a time (MediaWiki API's limit)."""
    lengths = {}
    batch_size = 50
    for start in range(0, len(titles), batch_size):
        batch = titles[start:start + batch_size]
        response = requests.get(
            MEDIAWIKI_API,
            params={
                'action': 'query',
                'prop': 'info',
                'titles': '|'.join(batch),
                'format': 'json',
            },
            headers={'User-Agent': USER_AGENT},
            timeout=30,
        )
        response.raise_for_status()
        for page in response.json()['query']['pages'].values():
            if 'title' in page and 'length' in page:
                lengths[page['title']] = page['length']
        time.sleep(0.2)
    return lengths


print('Fetching painter occupation subtree from Wikidata...')
painter_occupations = subclass_closure(PAINTER_QID)
occupation_qids = painter_occupations + [DRAUGHTSPERSON_QID]
watercolour_occupations = set(subclass_closure(WATERCOLOURIST_QID))
print(f'{len(occupation_qids)} occupation ids ({len(watercolour_occupations)} watercolour-flagged)')

print('Fetching artists born 1850 or later...')
born_after_1850 = fetch_artists(occupation_qids, 'YEAR(?dob) >= 1850')
print(f'  {len(born_after_1850)} rows')

print('Fetching artists born before 1850...')
born_before_1850 = fetch_artists(occupation_qids, 'YEAR(?dob) < 1850')
print(f'  {len(born_before_1850)} rows')

artists = pd.concat([born_after_1850, born_before_1850], ignore_index=True)
artists['watercolourist'] = artists['occ'].isin(watercolour_occupations)

artists = (
    artists
    .sort_values('watercolourist', ascending=False)  # keep the watercolourist=True row when a person has one
    .drop_duplicates(subset='qid', keep='first')
    .drop(columns='occ')
    .reset_index(drop=True)
)
print(f'{len(artists)} unique artists after dedup')

print('Checking article length to exclude stubs (many requests, takes a few minutes)...')
lengths = fetch_article_lengths(artists['title'].tolist())
artists['length'] = artists['title'].map(lengths)

before = len(artists)
artists = artists[artists['length'] >= MIN_ARTICLE_LENGTH_BYTES]
print(f'{before} -> {len(artists)} after excluding stubs under {MIN_ARTICLE_LENGTH_BYTES} bytes')

artists.to_parquet(OUTPUT_PATH, index=False)
print(f'Saved to {OUTPUT_PATH}')
