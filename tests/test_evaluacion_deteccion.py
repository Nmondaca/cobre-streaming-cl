"""Regresión de la calidad de detección: simulador + Detector, sin Beam ni GCP.

Corre unas pocas horas simuladas con semilla fija y exige un piso de detección y un techo de
falsos positivos. Si un cambio en el simulador o en las reglas empeora la detección, falla aquí
y no recién al mirar las métricas del README (24 h: 97,2 % detectado, 0,04 FP/h).
"""

from __future__ import annotations

from scripts.evaluar_deteccion import evaluar


def test_detecta_la_mayoria_de_los_episodios_con_pocos_falsos_positivos():
    r = evaluar(horas=3, semilla=42, umbral_z=5.0, margen_s=60)
    assert r["episodios_falla"] > 0
    assert r["tasa_deteccion"] >= 0.85
    assert r["falsos_positivos_por_hora"] <= 0.5
