# sikbus – zastávky z OSM

Generuje build (`osm_platforms.py`) z `osm/osm_dump.json`. Ruční párování: `osm_match.json`.

## Chyby v OSM

- node [1142707547](https://www.openstreetmap.org/node/1142707547) Ostrogašica: `network=bus=yes highway=bus_stop name=Mirlović Zagora I network=hr:Šikbus public_transport=platform ref=MIRLOVIC_ZAGORA_I` (má být `hr:Šikbus`)
- `ref=PARCIC` je na 2 uzlech: [1166992584](https://www.openstreetmap.org/node/1166992584), [14493376360](https://www.openstreetmap.org/node/14493376360) – v GTFS dostanou přípony _A, _B
- `ref=TROMILJA` je na 2 uzlech: [2407823021](https://www.openstreetmap.org/node/2407823021), [10961429702](https://www.openstreetmap.org/node/10961429702) – v GTFS dostanou přípony _A, _B
- `ref=TISNO_CENTAR` je na 2 uzlech: [5890368587](https://www.openstreetmap.org/node/5890368587), [14473486410](https://www.openstreetmap.org/node/14473486410) – v GTFS dostanou přípony _A, _B
- `ref=GREBASTICA_CENTAR` je na 2 uzlech: [11662755664](https://www.openstreetmap.org/node/11662755664), [11662755665](https://www.openstreetmap.org/node/11662755665) – v GTFS dostanou přípony _A, _B
- `ref=POKROVNIK_RASKRIZJE` je na 2 uzlech: [12843485760](https://www.openstreetmap.org/node/12843485760), [12843485761](https://www.openstreetmap.org/node/12843485761) – v GTFS dostanou přípony _A, _B
- `ref=BRNJICA_RASKRIZJE` je na 2 uzlech: [12843513076](https://www.openstreetmap.org/node/12843513076), [12843513077](https://www.openstreetmap.org/node/12843513077) – v GTFS dostanou přípony _A, _B
- `ref=SPARADICI` je na 2 uzlech: [14482244074](https://www.openstreetmap.org/node/14482244074), [14482244075](https://www.openstreetmap.org/node/14482244075) – v GTFS dostanou přípony _A, _B

## Párování zastávek jízdního řádu na relace

| linka | jízdní řád | OSM (ref bez přípony) | zastávky navíc (časy dopočítané) |
|---|---|---|---|
| 51 | 0 spárováno | – | – |
| 51A | 0 spárováno | – | – |
| 52 | 0 spárováno | – | – |
| 53 | 0 spárováno | – | – |
| 54 | 0 spárováno | – | – |
| 55 | 0 spárováno | – | – |
| 56 | 0 spárováno | – | – |
| 57 | 0 spárováno | – | – |
| 58 | 0 spárováno | – | – |
| 59 | 0 spárováno | – | – |
| 60 | 0 spárováno | – | – |
| 61 | 0 spárováno | – | – |
| 62 | 0 spárováno | – | – |
| 63 | 0 spárováno | – | – |
| 64 | 0 spárováno | – | – |
| 65 | 0 spárováno | – | – |
| 67 | 0 spárováno | – | – |
| 68 | 0 spárováno | – | – |
| 69 | 0 spárováno | – | – |
| 70 | 0 spárováno | – | – |
| 71 | 0 spárováno | – | – |
| 72 | 0 spárováno | – | – |
| 73 | 0 spárováno | – | – |
| 74 | 0 spárováno | – | – |
| 75 | 0 spárováno | – | – |
| 76 | 0 spárováno | – | – |
| 77 | 0 spárováno | – | – |
| 81 | 0 spárováno | – | – |
| 82 | 0 spárováno | – | – |

## Chybějící relace

- linka 51: v OSM není relace
- linka 51A: v OSM není relace
- linka 52: v OSM není relace
- linka 53: v OSM není relace
- linka 54: v OSM není relace
- linka 55: v OSM není relace
- linka 56: v OSM není relace
- linka 57: v OSM není relace
- linka 58: v OSM není relace
- linka 59: v OSM není relace
- linka 60: v OSM není relace
- linka 61: v OSM není relace
- linka 62: v OSM není relace
- linka 63: v OSM není relace
- linka 64: v OSM není relace
- linka 65: v OSM není relace
- linka 67: v OSM není relace
- linka 68: v OSM není relace
- linka 69: v OSM není relace
- linka 70: v OSM není relace
- linka 71: v OSM není relace
- linka 72: v OSM není relace
- linka 73: v OSM není relace
- linka 74: v OSM není relace
- linka 75: v OSM není relace
- linka 76: v OSM není relace
- linka 77: v OSM není relace
- linka 81: v OSM není relace
- linka 82: v OSM není relace

## Označník vybraný bez silnice

Označník pro směr se vybírá podle strany silnice, na které stojí (nejbližší silnice do 40 m). U těchto zastávek to nešlo (silnice chybí, oba označníky na stejné straně, křižovatka), takže rozhodla přípona _TAM/_ZPET podle ostatních zastávek linky nebo poloha dvojice.

- linka 52: PUTICANJE
- linka 53: LADEVCI
- linka 54: LOZOVAC_DRZAVNA_CESTA
- linka 56: KONJEVRATE
- linka 58: KONJEVRATE
- linka 60: ROGOZNICA_MAGISTRALA
- linka 62: ROGOZNICA_MAGISTRALA
- linka 64: OKLAJ
- linka 65: KNIN_MARKOVAC
- linka 67: ZAGROVIC
- linka 68: KOLASAC
- linka 70: OTAVICE
- linka 71: OKLAJ
- linka 73: ZAGROVIC
- linka 74: KNINSKO_POLJE, KNIN_MARKOVAC
- linka 76: KNINSKO_POLJE
