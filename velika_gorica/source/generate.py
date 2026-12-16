#!/usr/bin/env python3
"""Velika Gorica (Arriva city bus): timetables/*.txt from the departure tables of the PDFs.

The PDFs only give departures from both ends (and approximate passing times at one stop:
P Pleso, Ž Željeznički kolodvor, K Ključić Brdo, G Gudci); the stops come from the route maps
on page 2, the platforms from OSM (network=hr:CB_Velika_Gorica).  Running times are estimates
(RUN, minutes) – the arrival at the end and the passing times are written as "~" (timepoint 0),
stops in between as "a" (interpolated by distance).

Run:  python3 velika_gorica/source/generate.py   (writes velika_gorica/timetables/, stops_map.json)
"""
import json, os, re, sys

FEED = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(FEED, "..", ".github", "scripts"))
from build_hr_pdf import norm_name  # noqa: E402

# ---------------------------------------------------------------- stops (OSM ref groups)
# Opposite platforms of one stop that carry different names/numbers in OSM are joined into one
# stop (osm_match.json "join", written below); the platform of a trip is then chosen by the side
# of the road (direction of travel), not by the "smjer A/B" labels of the route maps.
JOIN = [["BANA_JOSIPA_JELACICA_32", "BANA_JOSIPA_JELACICA_21"],
        ["BANA_JOSIPA_JELACICA_76", "BANA_JOSIPA_JELACICA_79"],
        ["KOLODVORSKA_76", "KOLODVORSKA_63"],
        ["KOLODVORSKA_120", "KOLODVORSKA_141"],
        ["JOSIPOVICEVA_ULICA_2A", "JOSIPOVICEVA_ULICA_25"],
        ["STJEPANA_FABIJANCICA_JAPE_142", "STJEPANA_FABIJANCICA_JAPE_157"],
        ["GRADICI_KRALJA_TOMISLAVA_46", "GRADICI_KRALJA_TOMISLAVA_57"],
        ["GRADICKA_5", "GRADICKA_4"],
        ["GUDCI_46", "GUDCI_71"],
        ["PERSINOVEC_72", "PERSINOVEC_68"],
        ["NIKOLE_KRAMARICA_32", "NIKOLE_KRAMARICA_15"],
        ["TRG_MAJKE_HRVATICE_14", "TRG_MAJKE_HRVATICE_5"],
        ["ZAMLACKA_ULICA_22", "ZAMLACKA_ULICA_23"],
        ["RIBNICA_165", "RIBNICA_166"],
        ["VUKOVINSKA_ULICA_2", "VELIKOGORICKA_ULICA_47"],
        ["VINOGRADSKA", "BUSEVEC_PUT_ZA_PODVORNICU"]]
T = {3: "VELIKA_GORICA_3", 4: "VELIKA_GORICA_4", 5: "VELIKA_GORICA_5", 6: "VELIKA_GORICA_6", 7: "VELIKA_GORICA_7",
     8: "VELIKA_GORICA_8", 9: "VELIKA_GORICA_9", 10: "VELIKA_GORICA_10"}
ZK = "ZELJEZNICKI_KOLODVOR"
BJJ_IN = ["BANA_JOSIPA_JELACICA_76", "BANA_JOSIPA_JELACICA_32", ZK]                       # towards the station
BJJ_OUT = [ZK, "BANA_JOSIPA_JELACICA_KOLODVOR", "BANA_JOSIPA_JELACICA_32", "BANA_JOSIPA_JELACICA_76"]
KUSANEC = ["KUSANEC_MOST", "KUSANEC", "KUSANEC_OKUJSKI_PUT"]
# Velika Gorica – Mala Buna (lines 4, 5); "Ž": via Željeznički kolodvor
OUT_S = ["KNEZA_PORINA", "S_KOLARA_J_JELACICA"] + KUSANEC + ["OKUJE_LUGARNICA", "MALA_BUNA_PUT_ZA_SILJAKOVINU"]
OUT_S_ZK = ["KNEZA_PORINA"] + BJJ_IN + BJJ_OUT[1:] + ["S_KOLARA_J_JELACICA"] + KUSANEC + \
           ["OKUJE_LUGARNICA", "MALA_BUNA_PUT_ZA_SILJAKOVINU"]
IN_S = ["MALA_BUNA_PUT_ZA_SILJAKOVINU", "OKUJE_LUGARNICA"] + KUSANEC[::-1] + \
       ["S_KOLARA_J_JELACICA", "S_KOLARA_TESLINA", "KNEZA_PORINA"]
IN_S_ZK = ["MALA_BUNA_PUT_ZA_SILJAKOVINU", "OKUJE_LUGARNICA"] + KUSANEC[::-1] + \
          ["S_KOLARA_J_JELACICA"] + BJJ_IN + BJJ_OUT[1:] + ["S_KOLARA_J_JELACICA", "S_KOLARA_TESLINA", "KNEZA_PORINA"]
VB_SOUTH = ["VELIKA_BUNA", "KRUSAK_KAPELICA", "PODVORNICA", "PODVORNICKI_VIJENAC", "PODVORNICA_PUT_ZA_VELIKU_BUNU",
            "GRDANI", "VELIKA_BUNA_DRUZSTEVNI_DOM"]
KB = ["KLJUCICKA_36", "KLJUCIC_BRDO", "KLJUCICKA_36", "PUT_ZA_KLJUCIC_BRDO"]
VB_IN = ["VELIKA_BUNA_DRUZSTEVNI_DOM", "FILIPOVICI", "KOJCI", "BRKICI"]
KOZ = ["SILJAKOVINA_I", "SILJAKOVINA_II", "SILJAKOVINA_III_VETER_STANICA", "PUT_ZA_FIKETE", "KOZJACA_I",
       "KOZJACA_II", "KOZJACA_III", "KOZJACA"]
OKUJE = ["OKUJE_20", "OKUJE_CENTAR", "OKUJE_143", "MRACLIN_RASPELO", "RADICEVA_165A", "MRACLIN_CRKVA",
         "MRACLIN_ZELJEZ_STANICA"]
MRACLIN_OKUJE = ["KNEZA_PORINA", "S_KOLARA_J_JELACICA"] + KUSANEC + OKUJE
MRACLIN_OKUJE_IN = OKUJE[::-1] + KUSANEC[::-1] + ["S_KOLARA_J_JELACICA", "S_KOLARA_TESLINA", "KNEZA_PORINA"]
MRACLIN_S = ["VUKOVINA", "SISACKA_MRACLINSKA", "MRACLIN_ZELJEZ_STANICA"]
L1 = ["SETALISTE_F_LUCICA_16", "RAKARSKA_40", "KLARICI_4", "KLARICI_48", "ULICA_SIME_BRESCENSKOG_43",
      "PLESO_DRUZSTEVNI_DOM", "PLESKA_P_ZRINSKOG", "HRVATSKE_BRATSKE_ZAJEDNICE_41",
      "HRVATSKE_BRATSKE_ZAJEDNICE_ZAGREBACKA_UL", "KOLODVORSKA_48", "KOLODVORSKA_76", "KOLODVORSKA_120",
      "BANA_JOSIPA_JELACICA_KOLODVOR", "BANA_JOSIPA_JELACICA_32", "BANA_JOSIPA_JELACICA_76",
      "JOSIPOVICEVA_ULICA_2A", "STJEPANA_FABIJANCICA_JAPE_141", "STJEPANA_FABIJANCICA_JAPE_105",
      "STJEPANA_FABIJANCICA_JAPE_61"]
# Velika Gorica – Zagrebačka – Velika Mlaka (lines 12, 13): out via Zagrebačka 42, back via Goričanka
VM_OUT = ["ZAGREBACKA_42", "HRVATSKE_BRATSKE_ZAJEDNICE", "VELIKA_GORICA_GROBLJE", "PODBREZNICA",
          "ULICA_RUDOLFA_FIZIRA", "VELIKA_MLAKA_NADVOZNJAK"]
VM_IN = ["VELIKA_MLAKA_NADVOZNJAK", "ULICA_RUDOLFA_FIZIRA", "ZAGREBACKA", "GORICANKA", "KOLODVORSKA", "GALZENICA"]
LAZ = ["NOVO_CICE_JEZERO", "NOVO_CICE_SKOLA", "MALCI", "LAZINA_KAPELICA", "LAZINA_G_FILIPOVICI", "LAZINA"]
JAG = ["NOVO_CICE_JEZERO", "NOVO_CICE_SKOLA", "NOVO_CICE_69", "NOVO_CICE_CROATIA", "JAGODNO_OAZA",
       "JAGODNO_KAPELICA", "JAGODNO_PUT_ZA_CELAKE", "RIBNICA_165", "RIBNICA_152", "BRODEC_MLJEKARA"]
LAZ_BR = ["LAZINA", "LAZINA_DONJA", "RIBNICA_KISOV_BREG", "BRODEC_MLJEKARA"]
STRMEC_OUT = ["SETALISTE_F_LUCICA_16", "RAKARSKA_40", "RAKARJE", "KOBILIC", "PUT_ZA_BAPCE"]
STRMEC_IN = ["PUT_ZA_BAPCE", "KOBILIC", "RAKARJE", "KRALJA_ZVONIMIRA_9"]
LUK = ["GRADICI_KRALJA_TOMISLAVA_85", "LOMNICA_ODRANSKA_6", "LOMNICA_DOM_ZDRAVLJA", "LOMNICA_STEPANSKA_6_OKRETISTE"]
PETROVINA = ["GRADICKA_5", "GRADICI_DRUZSTEVNI_DOM", "GRADICI_NOVO_NASELJE", "PETROVINA_6", "PETROVINA_DRUZSTEVNI_DOM",
             "PETROVINA_6", "GRADICI_NOVO_NASELJE", "GRADICI_DRUZSTEVNI_DOM", "GRADICKA_5"]
KACICEVA_OUT = ["ZAGREBACKA_42", "KOLODVORSKA_48", "KACICEVA_KOLODVORSKA", "KACICEVA_VUKOMERICKA",
                "KACICEVA_POSTANSKA", "POSTANSKA_VUKOMERICKA", "GRADICI_KRALJA_TOMISLAVA_46"]
KACICEVA_IN = ["GRADICI_KRALJA_TOMISLAVA_46", "POSTANSKA_VUKOMERICKA", "KACICEVA_POSTANSKA", "KACICEVA_VUKOMERICKA",
               "KOLODVORSKA_48", "GALZENICA"]
CICKA = ["NOVO_CICE_JEZERO", "NOVO_CICE_69", "NOVO_CICE_CROATIA", "JAGODNO_OAZA", "JAGODNO_KAPELICA",
         "JAGODNO_PUT_ZA_CELAKE", "RIBNICA_165", "RIBNICA_BB", "POLJANA_ZELIN", "POLJANA_DONJA_PUT_ZA_CICKU_POLJANU",
         "CICKA_POLJANA_57", "CICKA_POLJANA", "CICKA_POLJANA_ZADRUZNI_DOM", "CICKA_POLJANA_BRACO",
         "CICKA_POLJANA_OKRETISTE"]
OGUL = ["NOVO_CICE_JEZERO", "VUKOVINSKA_ULICA_2", "UL_SELJINE_BRIGADE_54", "VUKOVINA", "SISACKA_MRACLINSKA",
        "BUSEVEC_IGRALISTE", "VINOGRADSKA", "VINOGRADSKA_ULICA_BREZA", "OGULINEC", "OGULINEC_SEPSKA",
        "OGULINEC_BENZINSKA_STANICA", "OGULINEC_OKRETISTE_TERMINAL"]
CEROV = ["LOMNICA_SLJUNCARA", "PUT_ZA_GORNJU_LOMNICU", "LUKAVEC_KANAL", "LUKAVEC_DOLENS_DD", "LUKAVEC_BUVERKE",
         "GUDCI_46", "PERSINOVEC", "PERSINOVEC_72", "DUBRANEC_SPOMENIK", "DUBRANEC_VIKEND_NASELJE", "DUBRANEC_CENTAR",
         "DUBRANEC_PUT_ZA_GUSTELNICU", "PRVONOZINA", "JEREBIC", "CEROVSKI_SKOLA", "CEROVSKI_SELO",
         "OKRETISTE_CEROVSKI_VRH"]
MICEVEC = ["NIKOLE_KRAMARICA_2_1", "NIKOLE_KRAMARICA_32", "TRG_MAJKE_HRVATICE_14", "ZAMLACKA_ULICA_22", "MICEVEC"]
SASI = ["CRNKOVEC", "SCITARJEVO_I", "SCITARJEVO_II", "SCITARJEVO_III", "SASI_OKRETISTE"]
STRMEC = ["CRNKOVEC_PUT_ZA_STRMEC", "CRNKOVEC_CENTAR", "LEKNENO_I", "LEKNENO_II", "STRMEC_BUKEVSKI",
          "STRMEC_BUKEVSKI_OKRETISTE"]
TUROPOLJE = ["VUKOVINA", "VUKOVINA_SKOLA", "PODOTOCIJE", "KUCE_42", "KUCE_PUT_ZA_CICKU_POLJANU", "KUCE_VETER_STANICA",
             "RAKITOVEC_I", "RAKITOVEC_II", "RAKITOVEC_III", "TUROPOLJE_I", "TUROPOLJE"]
MERIDIAN = ["BANA_JOSIPA_JELACICA_32", "BANA_JOSIPA_JELACICA_76", "JOSIPOVICEVA_ULICA_2A",
            "STJEPANA_FABIJANCICA_JAPE_142", "STAJALISTE_MERIDIAN_I", "STAJALISTE_MERIDIAN_II",
            "STAJALISTE_MERIDIAN_16_III"]

# line -> variant -> (stops, anchor stop or None); "A…" from Velika Gorica (dir 0), "B…" back
R = {
 "1": {"A": ([T[8]] + L1 + [T[8]], "PLESO_DRUZSTEVNI_DOM")},
 "2": {"A": ([T[10]] + VM_OUT[:3] + ["ZAGREBACKA", "GORICANKA", "KOLODVORSKA", "GALZENICA", "KNEZA_PORINA",
             "CRKVA_SV_PETRA_I_PAVLA", "KOLODVORSKA_76", "KOLODVORSKA_120", ZK], None),
       "B": ([ZK, "KOLODVORSKA_120", "KOLODVORSKA_76", "KACICEVA_KOLODVORSKA", "GORICANKA", "KOLODVORSKA",
              "GALZENICA", T[10]], None)},
 "3": {"A": ([ZK, "BANA_JOSIPA_JELACICA_KOLODVOR"] + MERIDIAN, None),
       "B": (MERIDIAN[::-1] + [ZK], None)},
 "4": {"A": ([T[3]] + OUT_S + ["PESINSKI_BREG", "PUT_ZA_KLJUCIC_BRDO"] + VB_SOUTH, None),
       "A*": ([T[3]] + OUT_S_ZK + ["PESINSKI_BREG", "PUT_ZA_KLJUCIC_BRDO"] + VB_SOUTH, ZK),
       "A#": ([T[3]] + OUT_S + ["PESINSKI_BREG", "PUT_ZA_KLJUCIC_BRDO"] + KB + VB_SOUTH, "KLJUCIC_BRDO"),
       "A!": ([T[3]] + OUT_S_ZK + ["PESINSKI_BREG", "PUT_ZA_KLJUCIC_BRDO"] + KB + VB_SOUTH, ZK),
       "B": (VB_IN + IN_S + [T[3]], None),
       "B*": (VB_IN + IN_S_ZK + [T[3]], ZK)},
 "5": {"A": ([T[4]] + OUT_S + KOZ, None),
       "A*": ([T[4]] + OUT_S_ZK + KOZ, ZK),
       "B": (KOZ[::-1] + IN_S + [T[4]], None),
       "B*": (KOZ[::-1] + IN_S_ZK + [T[4]], ZK)},
 "6": {"A": ([T[3]] + MRACLIN_OKUJE, None),
       "AS": ([T[3]] + MRACLIN_S, None),
       "B": (MRACLIN_OKUJE_IN + [T[3]], None),
       "BS": (MRACLIN_S[::-1] + [T[3]], None)},
 "7": {"A": ([T[7]] + TUROPOLJE, None),
       "B": (TUROPOLJE[::-1] + [T[7]], None)},
 "8": {"A": ([T[6]] + KACICEVA_OUT + LUK + ["LUKAVEC_DOLENSKA_SKOLSKA", "LUKAVEC"], None),
       "AP": ([T[6]] + KACICEVA_OUT + PETROVINA + LUK + ["LUKAVEC_DOLENSKA_SKOLSKA", "LUKAVEC"], None),
       "B": (["LUKAVEC"] + LUK[::-1] + KACICEVA_IN + [T[6]], None),
       "BP": (["LUKAVEC"] + LUK[::-1] + PETROVINA + KACICEVA_IN + [T[6]], None)},
 "9": {"A": ([T[5]] + LAZ, None),                                   # VG -> Lazina (mornings)
       "BJ": (LAZ_BR + JAG[::-1] + [T[5]], None),                     # Lazina -> Jagodno -> VG
       "AJ": ([T[5]] + JAG, None),                                    # VG -> Jagodno -> Brodec (afternoons)
       "B": (LAZ_BR[::-1] + LAZ[::-1] + [T[5]], None),                # Brodec -> Lazina -> VG
       "Š": ([T[5], "SETALISTE_F_LUCICA_16", "KRALJA_ZVONIMIRA_9"], None)},
 "10": {"A": ([T[5]] + CICKA, None), "B": (CICKA[::-1] + [T[5]], None)},
 "11": {"A": ([T[4]] + OGUL, None), "B": (OGUL[::-1] + [T[4]], None)},
 "12": {"A": ([T[7]] + VM_OUT + CEROV, "GUDCI_46"), "B": (CEROV[::-1] + VM_IN + [T[7]], "GUDCI_46")},
 "13": {"A": ([T[6]] + VM_OUT + MICEVEC, None), "B": (MICEVEC[::-1] + VM_IN + [T[6]], None)},
 "14": {"A": ([T[9]] + STRMEC_OUT + SASI, None), "B": (SASI[::-1] + STRMEC_IN + [T[9]], None)},
 "15": {"A": ([T[7]] + STRMEC_OUT + STRMEC, None), "B": (STRMEC[::-1] + STRMEC_IN + [T[7]], None)},
 "16": {"A": ([T[5], "ZRAKOPLOVNO_TEHNICKI_CENTAR"], None),
        "B": (["ZRAKOPLOVNO_TEHNICKI_CENTAR", T[5]], None)},
}

# estimated running times (minutes) per line/variant
RUN = {"1": {"A": 40}, "2": {"A": 15, "B": 12}, "3": {"A": 12, "B": 12},
       "4": {"A": 28, "A*": 35, "A#": 35, "A!": 42, "B": 25, "B*": 30},
       "5": {"A": 22, "A*": 32, "B": 22, "B*": 32},
       "6": {"A": 18, "AS": 13, "B": 18, "BS": 13}, "7": {"A": 25, "B": 25},
       "8": {"A": 20, "AP": 30, "B": 20, "BP": 30},
       "9": {"A": 10, "BJ": 22, "AJ": 15, "B": 17, "Š": 5}, "10": {"A": 20, "B": 20}, "11": {"A": 22, "B": 22},
       "12": {"A": 45, "B": 45}, "13": {"A": 20, "B": 20}, "14": {"A": 18, "B": 18}, "15": {"A": 25, "B": 25},
       "16": {"A": 10, "B": 10}}

# ---------------------------------------------------------------- departures
# (variant, day, departure, anchor time or None)
def L(variant, day, s):
    out = []
    for tok in s.split():
        if "/" in tok:
            a, b = tok.split("/")
            out.append((variant, day, a, b))
        else:
            out.append((variant, day, tok, None))
    return out

D = {}
D["1"] = (L("A", "R", "4:35/4:45 5:05/5:15 6:00/6:10 6:30/6:40 7:10/7:20 7:50/8:10 10:20/10:30 11:20/11:30 "
               "12:00/12:10 12:50/13:00 13:45/13:55 14:25/14:35 15:00/15:10 16:00/16:10 16:50/17:00 18:00/18:10 "
               "19:35/19:50 20:40/20:55")
          + L("A", "S", "5:20/5:30 8:40/8:50 9:10/9:20 12:20/12:30 14:20/14:30 19:15/19:30"))
D["2"] = (L("A", "R", "4:30 5:25 5:50 6:05 6:25 6:45 7:20 8:05 9:00 9:50 11:15 12:25 13:10 13:55 15:00 15:35 15:55 "
               "16:30 17:00 18:05 19:20 20:25 21:40")
          + L("B", "R", "4:50 5:45 6:10 6:25 6:45 7:05 7:40 8:25 9:25 10:15 11:40 12:45 13:40 14:15 15:20 15:55 "
                        "16:15 16:50 17:25 18:25 19:40 21:00 22:00")
          + L("A", "S", "4:30 5:30 6:25 12:25 13:55 15:55 19:25 20:40")
          + L("B", "S", "4:50 5:50 6:45 12:45 14:15 16:15 19:45 21:00"))
D["3"] = (L("A", "R", "6:10 7:05 7:35 8:05 9:30 14:15 15:20 16:20 17:00 18:20")
          + L("B", "R", "6:25 7:20 7:50 8:20 9:45 14:25 15:30 16:30 17:10 18:30")
          + L("A", "S", "7:05 9:25 14:15 15:15 17:00") + L("B", "S", "7:15 9:35 14:25 15:25 17:10"))
D["4"] = (L("A", "R", "3:45 4:45 6:50 9:30 11:50 13:00 18:50 21:10 22:00") + L("A#", "R", "5:45/6:05 10:40/11:00 14:35/14:55")
          + L("A*", "R", "16:05/16:15 17:15/17:25 23:05/23:15") + L("A!", "R", "19:50/20:00")
          + L("B*", "R", "4:15/4:35 5:15/5:35 6:20/6:40 7:20/7:40 12:20/12:40 15:15/15:35 19:20/19:40 20:20/20:40")
          + L("B", "R", "10:00 11:20 13:30 16:40 17:45 21:40 22:30 23:40")
          + L("A", "S", "3:55 5:00 14:45 18:00") + L("A#", "S", "6:00/6:20 12:00/12:20") + L("A!", "S", "19:25/19:35 23:05/23:15")
          + L("B*", "S", "4:25/4:45 5:30/5:50 15:15/15:35 20:20/20:40") + L("B", "S", "6:40 12:40 18:30 23:50")
          + L("A", "N", "4:30 5:55") + L("A#", "N", "11:00/11:20") + L("A!", "N", "16:05/16:15") + L("A*", "N", "23:05/23:15")
          + L("B", "N", "5:00 6:25 11:40 16:50 23:50"))
D["5"] = (L("A", "R", "4:25 5:40 8:40 10:30 11:45") + L("A*", "R", "14:00/14:15 15:10/15:25 16:35/16:50 18:10/18:25 20:40/20:55 23:00/23:15")
          + L("B*", "R", "5:00/5:25 6:20/6:45 12:20/12:45") + L("B", "R", "9:00 11:10 14:40 15:50 17:15 18:50 21:20 23:30")
          + L("A", "S", "4:20 5:30 11:00") + L("A*", "S", "14:00/14:15 16:00/16:15 20:30/20:45 23:00/23:15")
          + L("B", "S", "5:05 11:35 14:40 23:45") + L("B*", "S", "6:20/6:45 16:55/17:20 21:40/22:05")
          + L("A", "N", "5:40") + L("A*", "N", "14:00/14:15 21:00/21:15")
          + L("B*", "N", "6:20/6:45 21:40/22:05") + L("B", "N", "14:40"))
D["6"] = (L("AS", "R", "4:20 5:20 6:25") + L("A", "R", "10:00 11:30 12:20 14:05 15:20 16:20 17:20 19:40 21:00 22:05 23:10")
          + L("B", "R", "4:35 5:35 6:40") + L("BS", "R", "10:20 11:50 12:40 14:25 15:40 16:40 17:40 20:00 21:20 22:25 23:35")
          + L("AS", "S", "4:30 5:25 6:25") + L("A", "S", "11:30 15:30 17:20")
          + L("B", "S", "4:45 5:40 6:40") + L("BS", "S", "11:45 15:50 17:40"))
D["7"] = (L("A", "R", "4:00 5:00 5:55 7:00 8:00 9:30 10:45 12:00 13:00 14:05 15:15 16:20 18:05 19:35 21:00 21:50 23:00")
          + L("B", "R", "4:30 5:30 6:25 7:25 8:30 10:00 11:15 12:30 13:30 14:35 15:45 16:50 18:35 20:05 21:25 22:15 23:30")
          + L("A", "S", "4:00 5:00 6:00 7:10 10:30 12:00 14:00 16:20 18:00 20:00 21:20 22:45")
          + L("B", "S", "4:30 5:30 6:30 7:40 11:00 12:30 14:30 16:50 18:30 20:30 21:50 23:15")
          + L("A", "N", "9:00 14:20 17:50") + L("B", "N", "9:30 14:50 18:20"))
D["8"] = (L("A", "R", "5:35 6:25 7:15 12:15 13:35 14:30 15:40 16:35 18:40 19:35 21:10 22:00") + L("AP", "R", "9:20 10:35")
          + L("B", "R", "6:00 6:50 7:40 12:40 14:00 15:00 16:05 17:00 19:05 20:00 21:35 22:25") + L("BP", "R", "10:00 11:10")
          + L("A", "S", "7:00 10:00 14:00 19:00") + L("B", "S", "7:30 10:30 14:30 19:30")
          + L("A", "N", "7:00 13:00 19:00") + L("BP", "N", "7:30 13:30 19:30"))
D["9"] = (L("A", "R", "4:00 5:25 6:45 8:00 10:00") + L("BJ", "R", "4:10 5:40 7:00 8:15 10:15")
          + L("AJ", "R", "12:20 13:40 15:20 16:45 19:45 21:20 22:35") + L("B", "R", "12:35 13:55 15:35 17:05 20:05 21:35 22:50"))
D["10"] = (L("A", "R", "4:10 5:00 5:55 6:50 9:00 10:40 11:45 12:30 13:35 15:00 16:00 18:00 19:35 20:35 22:10 23:10")
           + L("B", "R", "4:30 5:25 6:20 7:20 9:30 11:10 12:05 12:50 14:00 15:25 16:20 18:30 20:05 21:05 22:40 23:40")
           + L("A", "S", "4:15 5:05 6:20 8:00 13:00 15:20 21:00 23:10") + L("B", "S", "4:40 5:30 6:40 8:30 13:30 15:40 21:30 23:40")
           + L("A", "N", "6:00 11:10 17:10 22:00") + L("B", "N", "7:00 11:30 17:30 22:20"))
D["11"] = (L("A", "R", "4:00 4:50 5:50 6:50 9:00 11:00 12:00 13:35 14:35 15:35 16:40 17:40 20:05 21:10 23:10")
           + L("B", "R", "4:25 5:20 6:20 7:20 9:30 11:30 12:30 14:05 15:05 16:05 17:10 18:10 20:35 21:40 23:40")
           + L("A", "S", "4:10 5:00 7:10 11:30 14:10 16:10 19:20 22:20") + L("B", "S", "4:35 5:25 7:40 12:00 14:40 16:40 19:50 22:50"))
D["12"] = (L("A", "R", "3:25/3:50 5:15/5:40 8:10/8:35 11:25/11:50 13:45/14:10 16:40/17:05 19:45/20:10 22:30/22:55")
           + L("B", "R", "4:20/4:40 6:10/6:30 9:05/9:25 12:20/12:40 14:40/15:00 17:35/17:55 20:40/21:00 23:25/23:45")
           + L("A", "S", "4:05/4:30 6:05/6:30 14:15/14:40 19:40/20:05") + L("B", "S", "5:00/5:20 7:00/7:20 15:10/15:30 20:35/20:55")
           + L("A", "N", "6:05/6:30 12:10/12:30 19:40/20:05") + L("B", "N", "7:00/7:20 13:00/13:20 20:35/20:55"))
D["13"] = (L("A", "R", "5:10 6:20 7:10 9:30 11:20 12:20 13:40 14:40 16:15 18:45 19:40 20:30 22:10")
           + L("B", "R", "5:35 6:45 7:35 9:55 11:45 12:45 14:05 15:05 16:40 19:10 20:05 20:55 22:35")
           + L("A", "S", "6:50 9:50 13:00 17:50 20:00") + L("B", "S", "7:15 10:15 13:25 18:15 20:25")
           + L("A", "N", "6:50 12:50 18:00") + L("B", "N", "7:15 13:15 18:25"))
D["14"] = (L("A", "R", "4:40 5:40 6:40 8:30 11:30 12:20 14:20 15:20 16:20 18:40 20:00 22:30")
           + L("B", "R", "5:00 6:00 7:00 8:50 11:50 12:40 14:40 15:40 16:40 19:00 20:20 22:50")
           + L("A", "S", "5:30 7:00 10:30 12:00 14:30 18:00 21:30") + L("B", "S", "5:50 7:20 10:50 12:20 14:50 18:20 21:50")
           + L("A", "N", "5:40 15:30 21:30") + L("B", "N", "6:00 15:50 21:50"))
D["15"] = (L("A", "R", "5:10 6:10 9:00 10:30 12:10 13:35 14:35 16:45 18:30 19:40 21:05 22:05")
           + L("B", "R", "5:40 6:40 9:30 11:00 12:40 14:05 15:05 17:15 19:00 20:10 21:35 22:35")
           + L("A", "S", "6:30 12:10 17:00") + L("B", "S", "7:00 12:40 17:30")
           + L("A", "N", "7:00 12:00 18:00") + L("B", "N", "7:30 12:30 18:30"))
D["16"] = L("A", "R", "7:20 15:15") + L("B", "R", "7:35 15:35")
# line 9: the 7:00 from Lazina goes on, on school days, via Šetalište to Kralja Zvonimira 9 (secondary school)
EXTRA = {"9": [("Š", "RŠ", "7:22", None)]}

TITLES = {"A": "", "B": ""}
NAMES = {"1": "Kružna urbana linija", "2": "Velika Gorica – Željeznički kolodvor", "3": "Željeznički kolodvor – Meridian 16",
         "4": "Velika Gorica – Velika Buna", "5": "Velika Gorica – Kozjača", "6": "Velika Gorica – Mraclin",
         "7": "Velika Gorica – Turopolje", "8": "Velika Gorica – Lukavec", "9": "Velika Gorica – Lazina – Ribnica",
         "10": "Velika Gorica – Čička Poljana", "11": "Velika Gorica – Ogulinec", "12": "Velika Gorica – Cerovski Vrh",
         "13": "Velika Gorica – Velika Mlaka – Mičevec", "14": "Velika Gorica – Sasi", "15": "Velika Gorica – Strmec Bukevski",
         "16": "Velika Gorica – Zrakoplovno tehnički centar"}


def mins(t):
    h, m = map(int, t.split(":"))
    return h * 60 + m


def hm(m):
    return f"{m // 60}:{m % 60:02d}"


def main():
    dump = json.load(open(os.path.join(FEED, "osm", "osm_dump.json"), encoding="utf-8"))
    name, join = {}, {b: grp[0] for grp in JOIN for b in grp[1:]}
    for e in dump["elements"]:
        if e["type"] != "node":
            continue
        g = re.sub(r"_[A-D]$", "", e["tags"]["ref"])
        name.setdefault(g, e["tags"]["name"])
    for g, n in list(name.items()):  # joined pairs: "Kolodvorska 63 / 76"
        if g in join:
            continue
        others = [name[b] for b in join if join[b] == g and b in name]
        if others:
            ws = [x.split() for x in [n] + others]
            common = []
            for t in zip(*ws):
                if len(set(t)) > 1:
                    break
                common.append(t[0])
            rest = sorted({" ".join(w[len(common):]) for w in ws}, key=lambda r: (len(r), r))
            if common:
                name[g] = " ".join(common) + (" " + " / ".join(rest) if all(rest) else "")
            else:
                name[g] = " / ".join([n] + others)
    if "VELIKA_GORICA_9" not in name and "VELIKA_GORIZA_9" in name:
        for vs in R.values():
            for v, (stops, anc) in list(vs.items()):
                vs[v] = ([("VELIKA_GORIZA_9" if x == "VELIKA_GORICA_9" else x) for x in stops], anc)
    with open(os.path.join(FEED, "osm_match.json"), "w", encoding="utf-8") as f:
        json.dump({"_comment": "join: protisměrná nástupiště jedné zastávky s různými ref (generuje source/generate.py)",
                   "join": JOIN, "platform": {"6|KUSANEC_OKUJSKI_PUT": "KUSANEC_OKUJSKI_PUT_C"}},
                  f, ensure_ascii=False, indent=1)
    smap, missing = {}, set()
    os.makedirs(os.path.join(FEED, "timetables"), exist_ok=True)
    for line, variants in R.items():
        deps = D.get(line, []) + EXTRA.get(line, [])
        out = [f"# Linija {line} – {NAMES[line]}", "# generováno: source/generate.py (z PDF jízdních řádů na arriva.com.hr)",
               "# ~ = odhad / přibližný průjezdní čas, a = dopočítáno podle vzdálenosti", ""]
        for v, (stops, anchor) in variants.items():
            trips = sorted([x for x in deps if x[0] == v], key=lambda x: ("RSN".index(x[1][0]), mins(x[2])))
            if not trips:
                continue
            for g in stops:
                if g not in name:
                    missing.add(g)
            d = 0 if v.startswith("A") or v == "Š" else 1
            nm = [name.get(g, g) for g in stops]
            via = {"A*": "přes Željeznički kolodvor", "B*": "přes Željeznički kolodvor", "A#": "přes Ključić Brdo",
                   "A!": "přes Željeznički kolodvor a Ključić Brdo", "AS": "přes Sisačku cestu", "BS": "přes Sisačku cestu",
                   "AP": "přes Petrovinu", "BP": "přes Petrovinu", "AJ": "přes Jagodno", "BJ": "přes Jagodno",
                   "Š": "školní dny"}.get(v)
            out.append(f"[{nm[0]} - {nm[-1]}{' (' + via + ')' if via else ''} dir={d}]")
            out.append("days | " + " | ".join(x[1] for x in trips))
            ai = stops.index(anchor) if anchor else None
            for i, (g, n) in enumerate(zip(stops, nm)):
                cells = []
                for _, day, dep, anc in trips:
                    if i == 0:
                        cells.append(dep)
                    elif i == len(stops) - 1:
                        cells.append("~" + hm(mins(dep) + RUN[line][v]))
                    elif i == ai and anc:
                        cells.append("~" + anc)
                    else:
                        cells.append("a")
                out.append(f"{n:<42} | " + " | ".join(f"{c:<6}" for c in cells))
                smap[norm_name(n)] = g
            out.append("")
        with open(os.path.join(FEED, "timetables", f"{line}.txt"), "w", encoding="utf-8") as f:
            f.write("\n".join(out))
    with open(os.path.join(FEED, "stops_map.json"), "w", encoding="utf-8") as f:
        json.dump(dict(sorted(smap.items())), f, ensure_ascii=False, indent=1)
    with open(os.path.join(FEED, "stations.txt"), "w", encoding="utf-8") as f:
        f.write("stop_id,stop_name,stop_lat,stop_lon,zone_id\n")
        for g in sorted(set(smap.values())):
            f.write(f'{g},"{name.get(g, g)}",,,\n')
    if missing:
        print("chybí v OSM:", sorted(missing))


if __name__ == "__main__":
    main()
