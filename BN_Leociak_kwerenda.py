# -*- coding: utf-8 -*-
"""Kwerenda przedmiotowa BN: Jacek Leociak, Biografie ulic.
Dokumentacja: https://data.bn.org.pl/docs/bibs
"""

#%% Importy i konfiguracja
from pathlib import Path
from urllib.parse import urljoin, urlencode
from datetime import datetime
import hashlib
import json
import re
import time

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

BASE_URL = 'https://data.bn.org.pl/api/institutions/bibs.json'
OUTPUT_DIR = Path('data')
QUERIES = [
    ('subjectWork', 'Biografie ulic'),
    ('subject', 'Leociak'),
    ('title', 'Biografie ulic'),
    # Warianty dodatkowe, gdy tytuł właściwy nie został zindeksowany:
    ('subjectWork', 'żydowskich ulicach Warszawy'),
    ('title', 'żydowskich ulicach Warszawy'),
]
KINDS = {'artykuł', 'książka', 'e-book'}
WORK_RE = re.compile(r'biografi(?:e|i|ach|ami|om)\s+ulic|żydowskich\s+ulicach\s+warszawy', re.I)


def as_text(value):
    if value is None:
        return ''
    if isinstance(value, (list, tuple)):
        return ' | '.join(as_text(v) for v in value)
    if isinstance(value, dict):
        return json.dumps(value, ensure_ascii=False)
    return str(value)


#%% Funkcje do MARC21 i pobierania danych

def marc_values(record, tag, subfields=None):
    """Zachowuje powtarzalność pól. Opcjonalnie wybiera konkretne podpola."""
    result = []
    for field in (record.get('marc') or {}).get('fields', []):
        if tag not in field:
            continue
        value = field[tag]
        if isinstance(value, dict):
            parts = []
            for subfield in value.get('subfields', []):
                for key, val in subfield.items():
                    if subfields is None:
                        parts.append(f'${key} {as_text(val)}')
                    elif key in subfields:
                        parts.append(as_text(val))
            if parts:
                result.append(' '.join(parts))
        else:
            result.append(as_text(value))
    return ' | '.join(result)


def record_key(record):
    api_id = as_text(record.get('id'))
    control_id = marc_values(record, '001')
    if api_id:
        return 'id:' + api_id
    if control_id:
        return '001:' + control_id
    return 'hash:' + hashlib.sha256(json.dumps(record, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def get_all_records(session, field, value):
    records = []
    url = BASE_URL
    params = {field: value, 'limit': 100, 'boolean': 'true'}
    visited = set()
    page = 0
    while url:
        response = session.get(url, params=params, timeout=(15, 90))
        response.raise_for_status()
        if response.url in visited:
            raise RuntimeError(f'Powtórzona strona API: {response.url}')
        visited.add(response.url)
        data = response.json()
        if not isinstance(data.get('bibs'), list) or 'nextPage' not in data:
            raise ValueError(f'Nieoczekiwany format odpowiedzi API: {response.url}')
        records.extend(data['bibs'])
        page += 1
        print(f'{field}={value}: strona {page}, pobrano {len(records)}')
        next_page = data['nextPage']
        url = urljoin(response.url, next_page) if next_page else ''
        params = None  # nextPage zawiera własne parametry
        if url:
            time.sleep(0.25)
    return records, page


#%% Budowanie wierszy: jeden rekord = jeden wiersz

def make_row(record, matched_queries):
    api_id = as_text(record.get('id'))
    title = marc_values(record, '245', 'abnp') or as_text(record.get('title'))
    author = marc_values(record, '100', 'abcd') or marc_values(record, '110', 'ab') or as_text(record.get('author'))
    genre = marc_values(record, '655', 'a') or as_text(record.get('genre'))
    subject = as_text(record.get('subject'))
    subject_work = as_text(record.get('subjectWork'))
    m600 = marc_values(record, '600')
    m630 = marc_values(record, '630')
    m787 = marc_values(record, '787')
    # Szukanie tytułu w metadanych; nie w pełnych tekstach.
    work_locations = []
    for name, value in [
        ('600 $t', marc_values(record, '600', 't')),
        ('630', marc_values(record, '630', 'alnp')),
        ('subjectWork', subject_work),
        ('787', marc_values(record, '787', 'st')),
        ('245', title),
        ('indeks title', as_text(record.get('title'))),
        ('500/504/505/520', ' '.join(marc_values(record, tag) for tag in ('500', '504', '505', '520'))),
        ('700 $t', marc_values(record, '700', 't')),
    ]:
        if WORK_RE.search(value):
            work_locations.append(name)
    work_query = any(q.startswith('subjectWork=') for q in matched_queries)
    title_query = any(q.startswith('title=') for q in matched_queries)
    work_hit = bool(work_locations or work_query or title_query)
    person_hit = bool(re.search(r'\bleociak\b', ' '.join([m600, subject]), re.I))
    review_hit = bool(re.search(r'recenzj', genre + ' ' + m787, re.I))
    kind = as_text(record.get('kind'))
    year = as_text(record.get('publicationYear'))
    year_match = re.search(r'(?<!\d)(?:18|19|20)\d{2}(?!\d)', year)
    year_num = int(year_match.group()) if year_match else None
    if work_hit:
        priority = '1 – tytuł dzieła / trafienie zapytania tytułowego'
    elif person_hit and review_hit:
        priority = '2 – Leociak i oznaczenie recenzji'
    elif person_hit:
        priority = '3 – Leociak jako temat'
    else:
        priority = '4 – pozostałe trafienie do sprawdzenia'
    return {
        'Priorytet': priority,
        'Autor': author,
        'Tytuł': title,
        'Rok': year,
        'Źródło (773 $t)': marc_values(record, '773', 't'),
        'Numer / strony (773 $g)': marc_values(record, '773', 'g'),
        'Typ': kind,
        'Gatunek (655)': genre,
        'Forma': as_text(record.get('formOfWork')),
        'Temat (API)': subject,
        'Temat: dzieło (API)': subject_work,
        '600 – osoba / dzieło': m600,
        '630 – dzieło': m630,
        '787 – powiązanie bibliograficzne': m787,
        '773 – dokument macierzysty': marc_values(record, '773'),
        '500 – uwagi': marc_values(record, '500'),
        '504 – bibliografia': marc_values(record, '504'),
        '505 – zawartość': marc_values(record, '505'),
        '520 – streszczenie': marc_values(record, '520'),
        'Wydawca': as_text(record.get('publisher')) or marc_values(record, '264', 'b'),
        'Miejsce wydania': as_text(record.get('placeOfPublication')) or marc_values(record, '264', 'a'),
        'Język': as_text(record.get('language')),
        'Dziedzina (658)': marc_values(record, '658', 'a'),
        'ISBN/ISSN': as_text(record.get('isbnIssn')),
        'Link do publikacji (856 $u)': marc_values(record, '856', 'u'),
        'ID API BN': api_id,
        '001 – numer kontrolny': marc_values(record, '001'),
        'Link do rekordu API': BASE_URL + '?' + urlencode({'id': api_id}) if api_id else '',
        'Zapytania': ' | '.join(sorted(matched_queries)),
        'Tytuł dzieła – pola': ' | '.join(work_locations),
        'Trafienie tytułowe': 'tak' if work_hit else 'nie',
        'Leociak w temacie': 'tak' if person_hit else 'nie',
        'Oznaczenie recenzji': 'tak' if review_hit else 'nie',
        'Rok liczbowy': year_num,
        'Weryfikacja ręczna': '',
        'Uwagi': '',
    }


#%% Wykonanie kwerendy i eksport do pliku

def main():
    OUTPUT_DIR.mkdir(exist_ok=True, parents=True)
    session = requests.Session()
    session.mount('https://', HTTPAdapter(max_retries=Retry(
        total=4, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=['GET'], respect_retry_after_header=True)))
    unique = {}
    log = []
    stamp = datetime.now().strftime('%Y-%m-%d')
    for field, value in QUERIES:
        query = f'{field}={value}'
        records, pages = get_all_records(session, field, value)
        keys = set()
        for record in records:
            key = record_key(record)
            keys.add(key)
            if key not in unique:
                unique[key] = {'record': record, 'queries': set()}
            unique[key]['queries'].add(query)
        log.append({'Data': stamp, 'Zapytanie': query, 'Strony API': pages,
                    'Rekordy zwrócone': len(records), 'Unikalne w zapytaniu': len(keys),
                    'URL': BASE_URL + '?' + urlencode({field: value, 'limit': 100, 'boolean': 'true'})})
    session.close()

    raw_path = OUTPUT_DIR / f'BN_Leociak_{stamp}_raw.json'
    with raw_path.open('w', encoding='utf-8') as f:
        json.dump([{'queries': sorted(v['queries']), 'record': v['record']} for v in unique.values()],
                  f, ensure_ascii=False, indent=2)

    # Nawet w przypadku zera wyników zachowujemy nagłówki i dziennik zapytań.
    columns = list(make_row({}, set()).keys())
    all_df = pd.DataFrame([make_row(v['record'], v['queries']) for v in unique.values()], columns=columns)
    all_df['Rok liczbowy'] = pd.to_numeric(all_df['Rok liczbowy'], errors='coerce')
    df = all_df[all_df['Typ'].str.strip().str.lower().isin(KINDS)].copy()
    other = all_df[~all_df['Typ'].str.strip().str.lower().isin(KINDS)].copy()
    df = df.sort_values(['Priorytet', 'Rok liczbowy', 'Autor'], ascending=[True, False, True], na_position='last')
    work = df[df['Trafienie tytułowe'] == 'tak']
    person = df[df['Leociak w temacie'] == 'tak']
    reviews = df[(df['Oznaczenie recenzji'] == 'tak') & ((df['Rok liczbowy'] >= 2018) | df['Rok liczbowy'].isna())]

    output = OUTPUT_DIR / f'BN_Leociak_{stamp}.xlsx'
    sheets = {'Wszystkie artykuly i ksiazki': df, 'Tytul dziela': work,
              'Leociak jako temat': person, 'Recenzje od 2018': reviews,
              'Inne typy i nieokreslone': other, 'Zapytania': pd.DataFrame(log)}
    with pd.ExcelWriter(output, engine='openpyxl') as writer:
        for name, table in sheets.items():
            table.to_excel(writer, sheet_name=name, index=False)
            ws = writer.sheets[name]
            ws.freeze_panes = 'D2' if name != 'Zapytania' else 'A2'
            ws.auto_filter.ref = ws.dimensions
            for col in ws.columns:
                width = max((len(str(cell.value or '')) for cell in col), default=12)
                ws.column_dimensions[col[0].column_letter].width = min(65, max(14, width + 2))
    print(f'\nUnikalne rekordy API: {len(all_df)}')
    print(f'Artykuły, książki i e-booki: {len(df)}')
    print(f'Trafienia tytułowe: {len(work)}; Leociak jako temat: {len(person)}')
    print(f'Oznaczone recenzje od 2018 lub bez ustalonej daty: {len(reviews)}')
    print(f'Inne typy: {len(other)}')
    print(f'Wynik XLSX: {output.resolve()}\nSurowe rekordy: {raw_path.resolve()}')
    return df, all_df, work, person, reviews


if __name__ == '__main__':
    final_df, all_df, df_work, df_person, df_reviews = main()
