# likaline – zastávky z OSM

Generuje build (`osm_platforms.py`) z `osm/osm_dump.json`. Ruční párování: `osm_match.json`.


## Párování zastávek jízdního řádu na relace

| linka | jízdní řád | OSM (ref bez přípony) | zastávky navíc (časy dopočítané) |
|---|---|---|---|
| 1 | 20 spárováno | – | – |
| 2 | 17 spárováno | – | – |
| 3 | 14 spárováno | – | – |
| 4 | 17 spárováno | – | – |
| 4B | 6 spárováno | – | – |
| 5 | 17 spárováno | – | – |
| 6 | 13 spárováno | – | – |
| 7 | 21 spárováno | – | – |
| 8 | 10 spárováno | – | – |
| 9 | 8 spárováno | – | – |
| 10 | 11 spárováno | – | – |
| 10A | 5 spárováno | – | – |
| 11 | 6 spárováno | – | – |
| 12 | 16 spárováno | – | – |
| 13 | 18 spárováno | – | – |
| 14 | 20 spárováno | – | – |
| 15 | 15 spárováno | – | – |
| 15B | 19 spárováno | – | – |
| 16 | 15 spárováno | – | – |
| 17 | 6 spárováno | – | – |
| 18 | 15 spárováno | – | – |
| 19 | 5 spárováno | – | – |
| 20 | 10 spárováno | – | – |
| 21 | 7 spárováno | – | – |
| 22 | 10 spárováno | – | – |
| 23 | 14 spárováno | – | – |

## Zastávky jízdního řádu, které chybí v relaci linky

Feed je bere podle ref z ostatních relací / sítě, ale do relace patří.

- linka 21: BUNICA, NOVI_VINODOLSKI
