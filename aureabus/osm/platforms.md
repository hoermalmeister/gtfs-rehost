# AureaBus – zastávky z OSM

Generuje build (`osm_platforms.py`) z `osm/osm_dump.json`. Ruční párování: `osm_match.json`.

## Chyby v OSM

- node [2653582101](https://www.openstreetmap.org/node/2653582101) Nova Ljeskovica: `network=` (má být `hr:Aureabus`)
- node [14461792373](https://www.openstreetmap.org/node/14461792373) Komarovci: `network=hr:Aurabus` (má být `hr:Aureabus`)
- `KAPTO_TAM` a `KAPTOL_ZPET` beru jako jednu zastávku `KAPTOL`
- `ref=BUCJE` je na 2 uzlech: [3151342098](https://www.openstreetmap.org/node/3151342098), [14466017873](https://www.openstreetmap.org/node/14466017873) – v GTFS dostanou přípony _A, _B
- `ref=ZAGRADE_III` je na 2 uzlech: [11223296137](https://www.openstreetmap.org/node/11223296137), [11223296142](https://www.openstreetmap.org/node/11223296142) – v GTFS dostanou přípony _A, _B
- `ref=ZAGRAE_II` je na 2 uzlech: [11223296161](https://www.openstreetmap.org/node/11223296161), [11223296164](https://www.openstreetmap.org/node/11223296164) – v GTFS dostanou přípony _A, _B
- `ref=ZAGRADE_I` je na 2 uzlech: [11223296194](https://www.openstreetmap.org/node/11223296194), [11223296196](https://www.openstreetmap.org/node/11223296196) – v GTFS dostanou přípony _A, _B

## Párování zastávek jízdního řádu na relace

| linka | jízdní řád | OSM (ref bez přípony) | zastávky navíc (časy dopočítané) |
|---|---|---|---|
| 1 | 11 spárováno | TORANJ_PAKRAC → `TOKANJ` | BATINJANI_2, DONJA_OBRIJEZ_2, PREKOPAKRA, TOKANJ_2, VELIKI_BANOVAC_2 |
| 2 | 15 spárováno | LIPIK_CENTAR → `LIPNIK`, ANTUNOVAC_I → `ANTUNOVAC_1` | FILIPOVAC_II, PAKRAC_BOLNICA |
| 3 | 7 spárováno | LIPIK_CENTAR → `LIPNIK`, BJELANOVAC → `BEJLANOVAC` | BENKOVAC, BIJELA_STIJENA, CAGE, FILIPOVAC_II, PAKRAC_BOLNICA, RADENOVCI, TRNAKOVAC |
| 4 | 8 spárováno | LIPIK_CENTAR → `LIPNIK`, DOBROVAC → `DOBROVAC_I` | FILIPOVAC_II, PAKRAC_BOLNICA |
| 5 | 6 spárováno | PAKRAC_II → `PARKAC_II` | – |
| 6 | 8 spárováno | LIPIK_CENTAR → `LIPNIK`, DOBROVAC → `DOBROVAC_I`, LIPIK_BOLNICA → `LIPNIK_BOLNICA` | FILIPOVAC_II, PAKRAC_BOLNICA |
| 7 | 29 spárováno | LIPIK_CENTAR → `LIPNIK`, BUCJE_PAKRAC → `BUCJE_A`, POZEGA_SIJACKA_CESTA → `SIJACKA_CESTA` | FILIPOVAC_II, PAKRAC_BOLNICA, PAKRAC_IVANA_GUNDULICA |
| 8 | 13 spárováno | POZEGA_SIJACKA_CESTA → `SIJACKA_CESTA` | BRESTOVAC_II |
| 9 | 15 spárováno | POZEGA_SIJACKA_CESTA → `SIJACKA_CESTA` | – |
| 10 | 9 spárováno | – | – |
| 11 | 14 spárováno | – | – |
| 12 | 14 spárováno | POZEGA_ULICA_PAVLA_RADICA → `POZEGA_PAVLA_RADICA` | – |
| 13 | 15 spárováno | POTOCANI → `POTOČANI` | – |
| 14 | 10 spárováno | – | – |
| 15 | 19 spárováno | POZEGA_SSC → `SSC`, KUTJEVO_UL_VINKOMIR → `KUTJEVO_VINKOMIR`, POZEGA_BOLNICA → `BOLNICA` | – |
| 15A | 21 spárováno | HRNJEVAC → `HRNJAVEC`, POZEGA_SSC → `SSC`, KUTJEVO_UL_VINKOMIR → `KUTJEVO_VINKOMIR`, POZEGA_BOLNICA → `BOLNICA` | – |
| 16 | 22 spárováno | POZEGA_SSC → `SSC`, KUTJEVO_UL_VINKOMIR → `KUTJEVO_VINKOMIR`, POZEGA_BOLNICA → `BOLNICA` | – |
| 17 | 25 spárováno | POZEGA_SSC → `SSC`, POZEGA_BOLNICA → `BOLNICA` | – |
| 18 | 5 spárováno | – | – |
| 19 | 6 spárováno | – | – |
| 20 | 10 spárováno | PLETERNICA → `PLETERNICA_II`, PLETERNICA_IVANINDVORSKA_UL → `IVANODVORSKA_ULICA` | – |
| 21 | 11 spárováno | PLETERNICA → `PLETERNICA_II` | – |
| 22 | 13 spárováno | PLETERNICA → `PLETERNICA_II` | – |
| 23 | 14 spárováno | – | – |
| 24 | 18 spárováno | – | – |
| 25 | 26 spárováno | ZAGRADE_II → `ZAGRAE_II`, BUCJE → `BUCJE_B` | – |
| 26 | 8 spárováno | PLETERNICA → `PLETERNICA_II`, RATKOVICA → `RAKTOVICA` | – |
| 27 | 14 spárováno | – | – |
| 28 | 5 spárováno | – | – |
| 29 | 5 spárováno | ANTUNOVAC_R → `ANTUNOVAC_1` | ANTUNOVAC_III |
| 30 | 7 spárováno | LIPIK_CENTAR → `LIPNIK`, DOBROVAC → `DOBROVAC_I` | PAKRAC_BOLNICA |

## Zastávky navíc, které spoj přeskočil (vynechal i spárovanou zastávku mezi nimi)

- linka 1: BATINJANI → MALI_BANOVAC, nevložené: TOKANJ_2
- linka 1: GORNJA_OBRIJEZ → BATINJANI, nevložené: BATINJANI_2, TOKANJ_2
- linka 1: MALI_BANOVAC → BATINJANI, nevložené: TOKANJ_2
- linka 2: ANTUNOVAC_1 → MARINO_SELO, nevložené: ANTUNOVAC_III
- linka 2: MARINO_SELO → ANTUNOVAC_1, nevložené: ANTUNOVAC_III
- linka 29: MARINO_SELO → POLJANA, nevložené: ANTUNOVAC_III
- linka 29: POLJANA → MARINO_SELO, nevložené: ANTUNOVAC_III

## Označník vybraný bez silnice

Označník pro směr se vybírá podle strany silnice, na které stojí (nejbližší silnice do 40 m). U těchto zastávek to nešlo (silnice chybí, oba označníky na stejné straně, křižovatka), takže rozhodla přípona _TAM/_ZPET podle ostatních zastávek linky nebo poloha dvojice.

- linka 5: PAKRAC_I
- linka 12: KANTROVCI_R
- linka 14: KAPTOL
- linka 15: KUTJEVO_GROBLJE
- linka 20: BUK
- linka 26: RAKTOVICA
