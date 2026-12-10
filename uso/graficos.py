"""python -m uso.graficos: os gráficos do README, a partir de resultados/*.json."""
import json

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

from uso.base import RAIZ

RES, IMG = RAIZ / "resultados", RAIZ / "imagens"
COR = {"pandas": "#257de0", "spark": "#f47230", "pandas_blocos": "#00b894"}
NOME = {"pandas": "pandas (tudo na memória)", "spark": "Spark local[8]", "pandas_blocos": "pandas, uma foto por vez"}
TEXTO, TEXTO2 = "#191919", "#666666"
EVENTOS = {0.025: 0.79, 0.25: 15.5, 1: 39.9, 3: 120.0}


def _eixo(ax):
    for lado in ("top", "right"):
        ax.spines[lado].set_visible(False)
    ax.spines["left"].set_color("#cccccc")
    ax.spines["bottom"].set_color("#cccccc")
    ax.tick_params(colors=TEXTO2)
    ax.grid(axis="y", color="#eeeeee", linewidth=0.8)
    ax.set_axisbelow(True)


def motores():
    linhas = json.loads((RES / "motores.json").read_text(encoding="utf-8"))
    linhas += json.loads((RES / "pandas_blocos.json").read_text(encoding="utf-8"))
    fig, ax = plt.subplots(figsize=(8, 4.6), dpi=150)
    _eixo(ax)
    for motor in ("pandas", "pandas_blocos", "spark"):
        pts = sorted((EVENTOS[r["config"]["escala"]], r) for r in linhas if r["config"]["motor"] == motor)
        ok = [(x, r["segundos"]) for x, r in pts if not r.get("falhou")]
        ax.plot([x for x, _ in ok], [y for _, y in ok], color=COR[motor], linewidth=2, marker="o", markersize=8,
                markeredgecolor="white", markeredgewidth=2, label=NOME[motor])
        for x, r in pts:
            if r.get("falhou"):
                ax.plot([x], [0], marker="X", markersize=11, color=COR[motor], markeredgecolor="white")
                ax.annotate(f"sem memória\n(morto com {r['rodadas'][0]['pico_gb']:.1f} GB)", (x, 0), textcoords="offset points", xytext=(-30, 10),
                            color=TEXTO, fontsize=9)
        x, y = ok[-1]
        ax.annotate(f"{y:.0f} s", (x, y), textcoords="offset points", xytext=(8, 4), color=TEXTO, fontsize=9)
    ax.set_xscale("log")
    ax.set_xticks(list(EVENTOS.values()), [f"{v:g}M" for v in EVENTOS.values()])
    ax.minorticks_off()
    ax.set_xlabel("eventos de uso (escala log)", color=TEXTO2)
    ax.set_ylabel("segundos (mediana de 3)", color=TEXTO2)
    ax.set_title("Features de uso das 15 fotos: tempo por motor", color=TEXTO, loc="left", fontsize=12)
    ax.legend(frameon=False, labelcolor=TEXTO, loc="upper left")
    fig.tight_layout()
    fig.savefig(IMG / "motores.png")


if __name__ == "__main__":
    IMG.mkdir(exist_ok=True)
    motores()
