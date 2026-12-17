# ATSK – zastávky do OSM (atsk_josm.osm)

Zdroj: `atsk/source/atsk_stops.txt` (299 zastávek). network `hr:KaŽu_IDE_BUS` → `hr:ATSK`; u spárovaných zastávek jméno, ref (stop_id) a poloha ze stops.txt.

- upravené existující zastávky (poloha, jméno, ref, network): **102**
- nové zastávky: **197**
- zastávky KaŽu bez protějšku v stops.txt (jen network): **121**
- bus_stop na silnici u nové zastávky → `public_transport=stop_position` (bez highway=bus_stop): **10**

## Spárované zastávky

| stop_id | jméno (ATSK) | OSM node | jméno v OSM | ref v OSM | posun |
|---|---|---|---|---|---|
| 388 | Vučjak (Zagradci) | [479508016](https://www.openstreetmap.org/node/479508016) | Zagradci | ZAGRADCI | 56 m |
| 8 | Skakavac (Brežani) | [2398431688](https://www.openstreetmap.org/node/2398431688) | – | – | 41 m |
| 146 | Bašćinska (Škola) | [5807534453](https://www.openstreetmap.org/node/5807534453) | – | – | 25 m |
| 18 | Banija (Naplatne) | [13885204591](https://www.openstreetmap.org/node/13885204591) | Banija naplatne | BANIJA_NAPLATNE_B | 21 m |
| 55 | Šišljavić | [826706271](https://www.openstreetmap.org/node/826706271) | – | – | 21 m |
| 296 | Tušilović II | [4427700379](https://www.openstreetmap.org/node/4427700379) | – | – | 20 m |
| 282 | Cerovac Vukmanički | [12088269667](https://www.openstreetmap.org/node/12088269667) | – | – | 20 m |
| 39 | Banija (Škola) | [14498793259](https://www.openstreetmap.org/node/14498793259) | Banija škola | BANIJA_SKOLA_B | 19 m |
| 4 | Vučjak (Kalvarija) | [14498803947](https://www.openstreetmap.org/node/14498803947) | Kalvarija | KALVARIJA_B | 19 m |
| 81 | Sud | [5480966224](https://www.openstreetmap.org/node/5480966224) | Sud | – | 18 m |
| 299 | Borlin (Ožujska) | [13484099516](https://www.openstreetmap.org/node/13484099516) | Borlin Ožujska | BORLIN_OZUJSKA | 16 m |
| 104 | Gradac | [6446572498](https://www.openstreetmap.org/node/6446572498) | – | – | 15 m |
| 241 | Ilovac (Tehnički) | [14498793266](https://www.openstreetmap.org/node/14498793266) | Ilovac | ILOVAC_C | 14 m |
| 54 | Mahično (Okretište) | [717442121](https://www.openstreetmap.org/node/717442121) | Mahićno most | MAHICNO_MOST | 14 m |
| 154 | Branimirova | [5967042990](https://www.openstreetmap.org/node/5967042990) | – | – | 12 m |
| 322 | Okić II | [629613770](https://www.openstreetmap.org/node/629613770) | – | – | 12 m |
| 147 | Bašćinska (Škola) | [626909997](https://www.openstreetmap.org/node/626909997) | – | – | 11 m |
| 142 | 13. Srpnja (ŠRC) | [2085744828](https://www.openstreetmap.org/node/2085744828) | – | – | 11 m |
| 324 | Brezova Glava II | [629613691](https://www.openstreetmap.org/node/629613691) | – | – | 11 m |
| 3 | Zagrad | [14498803949](https://www.openstreetmap.org/node/14498803949) | Zagrad | ZAGRAD_A | 11 m |
| 56 | Mala Jelsa (Raskrižje) | [4963929628](https://www.openstreetmap.org/node/4963929628) | Mala Jelsa | MALA_JELSA | 11 m |
| 141 | 13. Srpnja (ŠRC) | [11403651184](https://www.openstreetmap.org/node/11403651184) | – | – | 10 m |
| 140 | Skakavac (Slunjski Moravci) | [2398436005](https://www.openstreetmap.org/node/2398436005) | – | – | 10 m |
| 114 | Vodostaj | [9143284582](https://www.openstreetmap.org/node/9143284582) | – | – | 10 m |
| 170 | Željeznički | [12964959481](https://www.openstreetmap.org/node/12964959481) | – | – | 9 m |
| 118 | Dubovac (Pivovara) | [4963929632](https://www.openstreetmap.org/node/4963929632) | Pivovara | PIVOVARA_A | 9 m |
| 222 | Mala Jelsa | [12072104487](https://www.openstreetmap.org/node/12072104487) | – | – | 9 m |
| 178 | Gornje Stative | [14498803937](https://www.openstreetmap.org/node/14498803937) | Tropčić Brdo | TROPCIC_BRDO_B | 9 m |
| 43 | Logorište (Kružni tok) | [629613764](https://www.openstreetmap.org/node/629613764) | – | – | 8 m |
| 15 | Rakovac | [629613767](https://www.openstreetmap.org/node/629613767) | – | – | 8 m |
| 53 | Donje Pokupje (Kanal Kupa) | [14498793300](https://www.openstreetmap.org/node/14498793300) | Donje Pokupje Kanal Kupa | DONJE_POKUPJE_KANAL_KUPA_A | 8 m |
| 94 | Donje Pokupje | [14498793298](https://www.openstreetmap.org/node/14498793298) | Donje Pokupje | DONJE_POKUPJE_B | 7 m |
| 97 | Mahično (Crkva) | [717442141](https://www.openstreetmap.org/node/717442141) | Mahićno crkva | MAHICNO_CRKVA_A | 7 m |
| 102 | Donja Jelsa (škola) | [717543148](https://www.openstreetmap.org/node/717543148) | – | – | 7 m |
| 179 | Gornje Stative | [14498803938](https://www.openstreetmap.org/node/14498803938) | Tropčić Brdo | TROPCIC_BRDO_A | 7 m |
| 131 | Gornje Stative (Most) | [14498803936](https://www.openstreetmap.org/node/14498803936) | Gornje Stative | GORNJE_STATIVE_B | 7 m |
| 46 | Banija (Naplatne) | [2362830295](https://www.openstreetmap.org/node/2362830295) | Banija naplatne | BANIJA_NAPLATNE_A | 6 m |
| 72 | Dubovac (Dom zdravlja) | [4128148580](https://www.openstreetmap.org/node/4128148580) | Dom Zdravlja | DOM_ZDRAVLJA_B | 6 m |
| 82 | Dubovac (Dom zdravlja) | [4128148581](https://www.openstreetmap.org/node/4128148581) | Dom Zdravlja | DOM_ZDRAVLJA_A | 6 m |
| 174 | Jelaši (Benzinska) | [629613761](https://www.openstreetmap.org/node/629613761) | – | – | 6 m |
| 280 | Tuškani I | [14498803912](https://www.openstreetmap.org/node/14498803912) | Tuškani II | TUSKANI_II | 6 m |
| 235 | Dubovac (Pivovara) | [12579438780](https://www.openstreetmap.org/node/12579438780) | Pivovara | PIVOVARA_B | 6 m |
| 99 | Žumberačka | [4660639374](https://www.openstreetmap.org/node/4660639374) | – | – | 6 m |
| 48 | Senjska | [981409589](https://www.openstreetmap.org/node/981409589) | – | – | 5 m |
| 44 | Banija (Škola) | [14498793260](https://www.openstreetmap.org/node/14498793260) | Banija škola | BANIJA_SKOLA_A | 5 m |
| 112 | Rakovac (most) | [2284986877](https://www.openstreetmap.org/node/2284986877) | – | – | 5 m |
| 211 | Tušilović I | [582591034](https://www.openstreetmap.org/node/582591034) | – | – | 5 m |
| 158 | Cerovac Vukmanićki (Škola) | [629613695](https://www.openstreetmap.org/node/629613695) | – | – | 5 m |
| 113 | Jelaši (Goljaki Turanski) | [5455247349](https://www.openstreetmap.org/node/5455247349) | – | – | 5 m |
| 168 | Banija (Žitoproizvod) | [14498793261](https://www.openstreetmap.org/node/14498793261) | Banija Žitoproizvod | BANIJA_ZITOPROIZVOD_B | 5 m |
| 175 | Borlin (Tičarnica) | [4963929630](https://www.openstreetmap.org/node/4963929630) | Borlin Tičarnica | BORLIN_TICARNICA_A | 5 m |
| 148 | Riječka (Mokrice) | [6735532636](https://www.openstreetmap.org/node/6735532636) | – | – | 5 m |
| 152 | Šestićeva | [13276598667](https://www.openstreetmap.org/node/13276598667) | Šestićeva | – | 4 m |
| 167 | Nazorova | [13234010276](https://www.openstreetmap.org/node/13234010276) | Nazorova | – | 4 m |
| 169 | Banija (Žitoproizvod) | [13888502053](https://www.openstreetmap.org/node/13888502053) | Banija Žitoproizvod | BANIJA_ZITOPROIZVOD_A | 4 m |
| 143 | Aquatika | [8482313215](https://www.openstreetmap.org/node/8482313215) | – | – | 4 m |
| 85 | Jamadol (Groblje) | [6446572501](https://www.openstreetmap.org/node/6446572501) | – | – | 4 m |
| 75 | Krešimirova (Kružni tok) | [5493675113](https://www.openstreetmap.org/node/5493675113) | – | – | 4 m |
| 2 | Gornje Mekušje (Klanac) | [2085738320](https://www.openstreetmap.org/node/2085738320) | – | – | 4 m |
| 133 | Slunjska Selnica | [2398361225](https://www.openstreetmap.org/node/2398361225) | – | – | 4 m |
| 240 | Donje Pokupje | [14498793299](https://www.openstreetmap.org/node/14498793299) | Donje Pokupje | DONJE_POKUPJE_A | 4 m |
| 125 | Goršćaki (Škola) | [14498803911](https://www.openstreetmap.org/node/14498803911) | Goršćaki škola | GORSCAKI_SKOLA | 4 m |
| 91 | Zagrebačka (Ilovac) | [14498793264](https://www.openstreetmap.org/node/14498793264) | Ilovac | ILOVAC_A | 4 m |
| 195 | Koritinja | [2399102381](https://www.openstreetmap.org/node/2399102381) | – | – | 4 m |
| 221 | Mala Jelsa | [12072104486](https://www.openstreetmap.org/node/12072104486) | – | – | 4 m |
| 176 | Borlin (Gornja Jelsa) | [4963929629](https://www.openstreetmap.org/node/4963929629) | Borlin Gornja Jelsa | BORLIN_GORNJA_JELSA | 4 m |
| 132 | Borlin (Žumberačka) | [4963929631](https://www.openstreetmap.org/node/4963929631) | Borlin Žumberačka ulica | BORLIN_ZUMBERACKA_ULICA_B | 4 m |
| 100 | Žumberačka | [4660639373](https://www.openstreetmap.org/node/4660639373) | – | – | 4 m |
| 21 | Korzo | [1868845278](https://www.openstreetmap.org/node/1868845278) | Korzo | KARLOVAC_KORZO_B | 3 m |
| 38 | Korzo (Pošta) | [2268460742](https://www.openstreetmap.org/node/2268460742) | Korzo | KARLOVAC_KORZO_B | 3 m |
| 28 | Rakovac | [661786954](https://www.openstreetmap.org/node/661786954) | – | – | 3 m |
| 248 | Hrnetić (Groblje) | [6446572495](https://www.openstreetmap.org/node/6446572495) | – | – | 3 m |
| 111 | Izidora Kršnjavoga | [2284986883](https://www.openstreetmap.org/node/2284986883) | – | – | 3 m |
| 153 | Šestićeva | [13276591889](https://www.openstreetmap.org/node/13276591889) | Šestićeva | – | 3 m |
| 163 | Tušilović III | [12222222730](https://www.openstreetmap.org/node/12222222730) | – | – | 3 m |
| 208 | Tušilović (Škola) | [582591033](https://www.openstreetmap.org/node/582591033) | – | – | 3 m |
| 210 | Tušilović I | [582591035](https://www.openstreetmap.org/node/582591035) | – | – | 3 m |
| 14 | Zagrad | [479507839](https://www.openstreetmap.org/node/479507839) | Zagrad | ZAGRAD_B | 3 m |
| 166 | Dubovac (Groblje) | [14498803945](https://www.openstreetmap.org/node/14498803945) | Groblje | GROBLJE_B | 3 m |
| 95 | Donje Pokupje (Kanal Kupa) | [717442267](https://www.openstreetmap.org/node/717442267) | Donje Pokupje Kanal Kupa | DONJE_POKUPJE_KANAL_KUPA_B | 3 m |
| 105 | Gradac | [6446572499](https://www.openstreetmap.org/node/6446572499) | – | – | 3 m |
| 62 | Gornje Stative (Most) | [14498803935](https://www.openstreetmap.org/node/14498803935) | Gornje Stative | GORNJE_STATIVE_A | 3 m |
| 47 | Švarča (Bolnica) | [621923180](https://www.openstreetmap.org/node/621923180) | – | – | 3 m |
| 106 | Riječka (Mokrice) | [5475023004](https://www.openstreetmap.org/node/5475023004) | – | – | 3 m |
| 24 | Domobranska | [5489642335](https://www.openstreetmap.org/node/5489642335) | – | – | 2 m |
| 20 | Banija (Selce) | [14498793263](https://www.openstreetmap.org/node/14498793263) | Banija Selce | BANIJA_SELCE_B | 2 m |
| 45 | Banija (Selce) | [14498793262](https://www.openstreetmap.org/node/14498793262) | Banija Selce | BANIJA_SELCE_A | 2 m |
| 35 | Kamensko | [10304526097](https://www.openstreetmap.org/node/10304526097) | – | – | 2 m |
| 209 | Tušilović (Škola) | [629613688](https://www.openstreetmap.org/node/629613688) | – | – | 2 m |
| 98 | Mahično (Crkva) | [5914746797](https://www.openstreetmap.org/node/5914746797) | Mahićno crkva | MAHICNO_CRKVA_B | 2 m |
| 90 | Zagrebačka (Ilovac) | [14498793265](https://www.openstreetmap.org/node/14498793265) | Ilovac | ILOVAC_B | 2 m |
| 171 | Zagrebačka (Pojatno) | [14498793269](https://www.openstreetmap.org/node/14498793269) | Pojatno | POJATNO | 2 m |
| 93 | Zagrebačka (Orlovačka) | [12876327468](https://www.openstreetmap.org/node/12876327468) | Orlovačka | ORLOVACKA | 2 m |
| 151 | Borlin (Žumberačka) | [4963929634](https://www.openstreetmap.org/node/4963929634) | Borlin Žumberačka ulica | BORLIN_ZUMBERACKA_ULICA_A | 2 m |
| 214 | Borlin (Tičarnica) | [14498803939](https://www.openstreetmap.org/node/14498803939) | Borlin Tičarnica | BORLIN_TICARNICA_B | 2 m |
| 107 | Švarča DC3 | [666930956](https://www.openstreetmap.org/node/666930956) | – | – | 2 m |
| 108 | Švarča DC3 | [666930960](https://www.openstreetmap.org/node/666930960) | – | – | 2 m |
| 26 | Domobranska | [5489642334](https://www.openstreetmap.org/node/5489642334) | – | – | 1 m |
| 159 | Cerovac Vukmanićki (Škola) | [582591036](https://www.openstreetmap.org/node/582591036) | – | – | 1 m |
| 160 | Cerovac Vukmanićki (Kod mosta) | [5455233759](https://www.openstreetmap.org/node/5455233759) | – | – | 1 m |
| 12 | Dubovac (Groblje) | [2008246111](https://www.openstreetmap.org/node/2008246111) | Groblje | GROBLJE_A | 1 m |
| 27 | Turanj (Okretište) | [582585482](https://www.openstreetmap.org/node/582585482) | – | – | 0 m |

## Uzly na silnici převedené na stop_position

| nová zastávka | OSM node | jméno | vzdálenost |
|---|---|---|---|
| 74 Tržnica | [1164169922](https://www.openstreetmap.org/node/1164169922) | Tržnica | 11 m |
| 128 Vrtić Grabrik | [5493675114](https://www.openstreetmap.org/node/5493675114) | Bartola Kašića | 11 m |
| 126 Drežnik (Most grada Alesandrije) | [2362832149](https://www.openstreetmap.org/node/2362832149) | – | 8 m |
| 10 Vučjak (Furači) | [2647918677](https://www.openstreetmap.org/node/2647918677) | Furači | 10 m |
| 217 Vučjak (Mejaški-Pogačići) | [2647918551](https://www.openstreetmap.org/node/2647918551) | Mejaški Pogačići | 6 m |
| 5 Vučjak | [2647918929](https://www.openstreetmap.org/node/2647918929) | Vučjak | 23 m |
| 279 Vukoder | [12205684163](https://www.openstreetmap.org/node/12205684163) | Vukoder | 6 m |
| 58 Tuškani (DVD) | [12301990072](https://www.openstreetmap.org/node/12301990072) | Tuškani DVD | 14 m |
| 281 Tuškani II | [1254433110](https://www.openstreetmap.org/node/1254433110) | Tuškani I | 6 m |
| 276 Mahično-pruga | [2405676924](https://www.openstreetmap.org/node/2405676924) | Mahićno pruga (?) | 22 m |

## Zastávky KaŽu bez protějšku (změněn jen network)

Bencetić (`BENCETIC`), Boševci (`BOSEVCI`), Brajakovo Brdo (`BRAJAKOVO_BRDO`), Brezarići (`BREZARICI_A`), Brezarići (`BREZARICI_B`), Brihovo (`BRIHOVO`), Brlenići I (`BRLENICI_I`), Brlenići II (`BRLENICI_II_A`), Brlenići II (`BRLENICI_II_B`), Brlenići III (`BRLENICI_III`), Bubnjarci (`BUBNJARCI`), Cvetkovići (`CVETKOVICI_A`), Cvetkovići (`CVETKOVICI_B`), Darići (`DARICI_A`), Darići (`DARICI_B`), Donje Prilišće (`DONJE_PRILISCE`), Donje Stative (`DONJE_STATIVE_A`), Donje Stative (`DONJE_STATIVE_B`), Donji Bukovac Žakanjski (`DONJI_BUKOVAC_ZAKANJSKI`), Draganić crkva (`DRAGANIC_CRKVA_A`), Draganić crkva (`DRAGANIC_CRKVA_B`), Draganić dom (`DRAGANIC_DOM_A`), Draganić dom (`DRAGANIC_DOM_B`), Draganić škola (`DRAGANIC_SKOLA_A`), Draganić škola (`DRAGANIC_SKOLA_B`), Dvorišće Ozaljsko (`DVORISCE_OZALJSKO`), Ertić (`ERTIC`), Fratrovci Ozaljski (`FRATROVCI_OZALJSKI`), Gornja Kupčina (`GORNJA_KUPCINA_A`), Gornja Kupčina (`GORNJA_KUPCINA_B`), Gornje Griče (`GORNJE_GRICE_A`), Gornje Griče (`GORNJE_GRICE_B`), Gornje Pokupje (`GORNJE_POKUPJE_A`), Gornje Pokupje (`GORNJE_POKUPJE_B`), Gornje Prilišće (?) (`GORNJE_PRILISCE`), Griče (`GRICE_A`), Griče (`GRICE_B`), Guci Draganački (`GUCI`), Izimje (`IZIMJE_A`), Izimje (`IZIMJE_B`), Jastrebarsko (`JASTREBARSKO`), Jaškovo (`JASKOVO`), Jurovski Brod (`JUROVSKI_BROD`), Kalvarija (`KALVARIJA_A`), Kamanjski (`KAMANJSKI_A`), Kamanjski (`KAMANJSKI_B`), Karlovac (`KARLOVAC`), Kobilji Breg (`KOBILJI_BREG_A`), Kobilji Breg (`KOBILJI_BREG_B`), Kohanjac (`KOHANJAC_A`), Kohanjac (`KOHANJAC_B`), Krašić I (`KRASIC_I`), Krašić II (`KRASIC_II_A`), Krašić II (`KRASIC_II_B`), Krašić škola (`KRASIC_SKOLA`), Ladišići (`LADISICI`), Lipnik I (`LIPNIK_I_A`), Lipnik I (`LIPNIK_I_B`), Lipnik II (?) (`LIPNIK_II`), Lug 1 (`LUG_1_A`), Lug 1 (`LUG_1_B`), Lug 2 (`LUG_2_A`), Lug 2 (`LUG_2_B`), Lug 3 (`LUG_3_A`), Lug 3 (`LUG_3_B`), Lulić (`LULIC_A`), Lulić (`LULIC_B`), Lulić (`LULIC_C`), Mala Paka (`MALA_PAKA`), Mali Erjavec (`MALI_ERJAVEC`), Mrzljaki (`MRZLJAKI_A`), Mrzljaki (`MRZLJAKI_B`), Netretić (`NETRETIC_A`), Netretić (`NETRETIC_B`), Netretić (`NETRETIC_C`), Novaki Petrovinski (`NOVAKI_A`), Novaki Petrovinski (`NOVAKI_B`), Novigrad na Dobri most (`NOVIGRAD_NA_DOBRI_MOST`), Novigrad na Dobri restoran (`NOVIGRAD_NA_DOBRI_RESTORAN`), Novigrad na Dobri vrtić (`NOVIGRAD_NA_DOBRI_VRTIC`), Orljakovo Brlog Grad (`ORLJAKOVO_BRLOG_GRAD`), Orljakovo Galez (`ORLJAKOVO_GALEZ`), Ozalj (`OZALJ`), Ozalj Groblje (`OZALJ_GROBLJE`), Ozalj Karlovačka cesta (`OZALJ_KARLOVACKA_CESTA`), Ozalj veterinarska stanica (`OZALJ_VETERINARSKA_STANICA_A`), Ozalj veterinarska stanica (`OZALJ_VETERINARSKA_STANICA_B`), Podbrežje (`PODBREZJE_A`), Podbrežje (`PODBREZJE_B`), Podbrežje Raspelo (`PODBREZJE_RASPELO`), Police Pirišće (`POLICE_PIRISCE`), Pravutina I (`PRAVUTINA_I`), Pravutina II (`PRAVUTINA_II`), Pribić (`PRIBIC`), Rešetarvo (?) (`RESETARVO`), Ribnik (`RIBNIK_A`), Ribnik (`RIBNIK_B`), Slapno I (`SLAPNO_I_A`), Slapno I (`SLAPNO_I_B`), Slapno II (`SLAPNO_II_A`), Slapno II (`SLAPNO_II_B`), Sračak (`SRACAK`), Stari Grad Ozalj (`STARI_GRAD_OZALJ`), Velika Paka (`VELIKA_PAKA`), Vinski Vrh (`VINSKI_VRH`), Vrh Kamanjski (`VRH_KAMANJSKI`), Vrhovac crkva (`VRHOVAC_CRKVA`), Vrhovac križanje (`VRHOVAC_KRIZANJE`), Vukšin Šipak (`VUKSIN_SIPAK_A`), Vukšin Šipak (`VUKSIN_SIPAK_B`), Zagradci Crkva (`ZAGRADCI_CRKVA`), Zagradci škola (`ZAGRADCI_SKOLA`), Zajačko selo (`ZAJACKO_SELO`), Zaluka Lipnička (`ZALUKA_LIPNICKA`), Zorkovac (?) (`ZORKOVAC`), Čeglje (`CEGLJE_A`), Čeglje (`CEGLJE_B`), Žakanje raspelo (`ZAKANJE_RASPELO_A`), Žakanje raspelo (`ZAKANJE_RASPELO_B`), Žakanje škola (`ZAKANJE_SKOLA_A`), Žakanje škola (`ZAKANJE_SKOLA_B`)
