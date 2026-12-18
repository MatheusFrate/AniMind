from collections import Counter
from datetime import datetime
import math
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import func
from sqlalchemy.orm import Session

from app.database import get_db
from app.models.models import Anime, User, UserAnime

router = APIRouter()

MONTH_LABELS = [
    "Jan", "Fev", "Mar", "Abr", "Mai", "Jun",
    "Jul", "Ago", "Set", "Out", "Nov", "Dez",
]


def _clean_float(value: Optional[float], digits: int = 2) -> Optional[float]:
    if value is None:
        return None
    fval = float(value)
    if math.isnan(fval) or math.isinf(fval):
        return None
    return round(fval, digits)


def _serialize_anime_item(ua: UserAnime, anime: Anime, target_year: int) -> Dict[str, Any]:
    eps = int(ua.num_episodes_watched or 0)
    dur_sec = float(anime.average_episode_duration or 0.0)
    hours = round((eps * dur_sec) / 3600.0, 2)

    days_span = None
    if ua.start_date and ua.finish_date:
        span = (ua.finish_date - ua.start_date).days + 1
        days_span = span if span >= 1 else 1

    genres = [g.strip() for g in (anime.genres or "").split(",") if g.strip()]
    score = int(ua.score) if (ua.score and ua.score > 0) else None
    mal_mean = _clean_float(anime.mean, 2)
    score_diff = (
        _clean_float(score - mal_mean, 2)
        if (score is not None and mal_mean is not None)
        else None
    )

    return {
        "id": int(anime.id),
        "title": anime.title,
        "main_picture": anime.main_picture,
        "status": ua.status or "unknown",
        "score": score,
        "mal_mean": mal_mean,
        "score_diff": score_diff,
        "eps_watched": eps,
        "total_eps": int(anime.num_episodes) if anime.num_episodes else None,
        "hours": hours,
        "media_type": anime.media_type or "unknown",
        "studio": anime.studio or "Desconhecido",
        "genres": genres,
        "start_date": ua.start_date.isoformat() if ua.start_date else None,
        "finish_date": ua.finish_date.isoformat() if ua.finish_date else None,
        "days_span": days_span,
        "started_in_year": bool(ua.start_date and ua.start_date.year == target_year),
        "finished_in_year": bool(ua.finish_date and ua.finish_date.year == target_year),
        "rewatched": bool(ua.is_rewatching or (ua.num_times_rewatched and ua.num_times_rewatched > 0)),
    }


def _build_persona(
    summary: Dict[str, Any],
    top_genres: List[Dict[str, Any]],
    top_studios: List[Dict[str, Any]],
    fastest_binges: List[Dict[str, Any]],
    target_year: int,
) -> Dict[str, Any]:
    """Deriva dinamicamente o arquétipo do ano a partir das métricas reais do usuário."""
    completed = summary["completed_in_year"]
    if completed == 0 and summary["total_in_year"] == 0:
        return {
            "badge": f"Arquétipo {target_year}",
            "title": "Explorador em Espera",
            "subtitle": f"Nenhum anime com data registrada em {target_year}.",
            "traits": [
                "Adicione datas de início/término no MyAnimeList para desbloquear sua análise anual.",
            ],
        }

    top_genre = top_genres[0]["name"] if top_genres else "Anime"
    top_studio = top_studios[0]["name"] if top_studios else None
    top_studio_count = top_studios[0]["count"] if top_studios else 0
    movies_ratio = (summary["movies_count"] / summary["total_in_year"]) if summary["total_in_year"] else 0.0
    fastest = fastest_binges[0] if fastest_binges else None

    if movies_ratio >= 0.30 and summary["movies_count"] >= 8:
        title = "O Cinéfilo Consistente" if summary["active_months_count"] >= 10 else "O Cinéfilo de Tela Cheia"
        subtitle = (
            f"Ativo em {summary['active_months_count']}/12 meses, com {summary['movies_count']} filmes "
            f"e média {summary['mean_score']:.2f}."
            if summary["mean_score"] is not None
            else f"Ativo em {summary['active_months_count']}/12 meses, com {summary['movies_count']} filmes assistidos."
        )
    elif fastest and fastest["days_span"] <= 3 and summary["total_episodes"] >= 300:
        title = f"O Maratonista de {top_genre}"
        subtitle = (
            f"Pico em {summary['peak_month']['label']} ({summary['peak_month']['completed_count']} concluídos) "
            f"e {summary['total_episodes']} episódios devorados."
        )
    elif summary["active_months_count"] >= 10:
        title = "O Cronômetro Regular"
        subtitle = (
            f"Presença constante em {summary['active_months_count']} de 12 meses, "
            f"somando {summary['total_hours']}h assistidas."
        )
    elif summary["mean_score"] is not None and summary["mal_mean_score"] is not None and (summary["mean_score"] - summary["mal_mean_score"]) <= -0.4:
        title = "O Crítico Cirúrgico"
        subtitle = (
            f"Nota média {summary['mean_score']:.2f} contra {summary['mal_mean_score']:.2f} do MAL "
            f"em {completed} obras concluídas."
        )
    else:
        title = f"O Explorador de {top_genre}"
        subtitle = (
            f"{completed} obras concluídas e {summary['total_episodes']} episódios assistidos em {target_year}."
        )

    traits: List[str] = []
    if top_genres:
        second_g = f" & {top_genres[1]['name']}" if len(top_genres) > 1 else ""
        traits.append(f"Dominou {top_genre}{second_g} ({top_genres[0]['count']} obras)")
    if fastest:
        traits.append(
            f"Maratona mais rápida: {fastest['title']} ({fastest['eps_watched']} eps em {fastest['days_span']} dia(s))"
        )
    if summary["active_months_count"] >= 12:
        traits.append("Consistência máxima: concluiu animes em todos os 12 meses")
    elif summary["peak_month"]["completed_count"] > 0:
        traits.append(
            f"Mês mais intenso: {summary['peak_month']['label']} com {summary['peak_month']['completed_count']} conclusões"
        )
    if top_studio:
        traits.append(f"Estúdio mais assistido: {top_studio} ({top_studio_count} obras)")

    return {
        "badge": f"Arquétipo {target_year}",
        "title": title,
        "subtitle": subtitle,
        "traits": traits,
    }


def _build_achievements(
    summary: Dict[str, Any],
    top_studios: List[Dict[str, Any]],
    fastest_binges: List[Dict[str, Any]],
    longest_journeys: List[Dict[str, Any]],
    target_year: int,
) -> List[Dict[str, str]]:
    badges: List[Dict[str, str]] = []
    if summary["active_months_count"] == 12:
        badges.append({
            "icon": "📅",
            "title": "12/12 Meses",
            "desc": f"Concluiu animes em todos os meses de {target_year}",
        })
    elif summary["peak_month"]["completed_count"] > 0:
        badges.append({
            "icon": "🔥",
            "title": f"Pico em {summary['peak_month']['label']}",
            "desc": f"{summary['peak_month']['completed_count']} obras concluídas em um único mês",
        })

    if summary["total_episodes"] >= 400:
        badges.append({
            "icon": "⚡",
            "title": "400+ Episódios",
            "desc": f"{summary['total_episodes']} episódios assistidos (~{summary['total_hours']}h)",
        })
    elif summary["total_episodes"] >= 200:
        badges.append({
            "icon": "📺",
            "title": f"{summary['total_episodes']} Episódios",
            "desc": f"Total de ~{summary['total_hours']}h na frente da tela",
        })

    if summary["movies_count"] >= 15:
        badges.append({
            "icon": "🎬",
            "title": f"Cinéfilo {target_year}",
            "desc": f"{summary['movies_count']} filmes assistidos no ano",
        })
    elif summary["movies_count"] >= 5:
        badges.append({
            "icon": "🍿",
            "title": "Sessão Cinema",
            "desc": f"{summary['movies_count']} filmes completados em {target_year}",
        })

    if fastest_binges and fastest_binges[0]["days_span"] <= 3:
        fb = fastest_binges[0]
        badges.append({
            "icon": "🚀",
            "title": "Maratona Relâmpago",
            "desc": f"{fb['title']} ({fb['eps_watched']} eps) em {fb['days_span']} dia(s)",
        })

    if longest_journeys and longest_journeys[0]["days_span"] >= 30:
        lj = longest_journeys[0]
        badges.append({
            "icon": "🧭",
            "title": "Longa Jornada",
            "desc": f"{lj['title']} levou {lj['days_span']} dias do início ao fim",
        })

    if top_studios:
        badges.append({
            "icon": "🏛️",
            "title": f"Fã de {top_studios[0]['name']}",
            "desc": f"{top_studios[0]['count']} obras desse estúdio em {target_year}",
        })

    if summary["rewatched_count"] > 0:
        badges.append({
            "icon": "🔁",
            "title": "Nostalgia",
            "desc": f"{summary['rewatched_count']} obra(s) reassistida(s) no ano",
        })

    return badges


def _compute_user_year_payload(
    user: User,
    rows: List[tuple],
    target_year: int,
    available_years: List[int],
) -> Dict[str, Any]:
    items = [
        _serialize_anime_item(ua, anime, target_year)
        for ua, anime in rows
        if (ua.start_date and ua.start_date.year == target_year)
        or (ua.finish_date and ua.finish_date.year == target_year)
    ]

    items.sort(
        key=lambda x: (x["finish_date"] or x["start_date"] or "0000-00-00", x["title"]),
        reverse=True,
    )

    completed = [x for x in items if x["status"] == "completed" and x["finished_in_year"]]
    in_progress = [x for x in items if x["status"] != "completed"]

    total_episodes = sum(x["eps_watched"] for x in items)
    total_hours = round(sum(x["hours"] for x in items), 1)
    total_days = round(total_hours / 24.0, 1)
    rewatched_count = sum(1 for x in items if x["rewatched"])

    scored_completed = [x for x in completed if x["score"] is not None]
    mean_score = (
        round(sum(x["score"] for x in scored_completed) / len(scored_completed), 2)
        if scored_completed
        else None
    )
    mal_scored = [x["mal_mean"] for x in scored_completed if x["mal_mean"] is not None]
    mal_mean_score = (
        round(sum(mal_scored) / len(mal_scored), 2)
        if mal_scored
        else None
    )

    monthly = []
    for idx, label in enumerate(MONTH_LABELS, start=1):
        ym = f"{target_year}-{idx:02d}"
        m_items = [x for x in completed if x["finish_date"] and x["finish_date"].startswith(ym)]
        monthly.append({
            "month": ym,
            "label": label,
            "completed_count": len(m_items),
            "episodes": sum(x["eps_watched"] for x in m_items),
            "hours": round(sum(x["hours"] for x in m_items), 1),
        })

    active_months_count = sum(1 for m in monthly if m["completed_count"] > 0)
    peak_month_obj = max(monthly, key=lambda m: (m["completed_count"], m["episodes"]))

    score_counts = Counter(x["score"] for x in completed if x["score"] is not None)
    score_distribution = {str(s): score_counts.get(s, 0) for s in range(1, 11)}

    genre_counter = Counter(g for x in items for g in x["genres"])
    top_genres = [{"name": k, "count": v} for k, v in genre_counter.most_common(8)]

    studio_counter = Counter(
        x["studio"] for x in items if x["studio"] and x["studio"] != "Desconhecido"
    )
    top_studios = [{"name": k, "count": v} for k, v in studio_counter.most_common(8)]

    media_counter = Counter(x["media_type"] for x in items if x["media_type"])
    media_types = dict(media_counter)

    completed_by_finish = sorted(
        completed,
        key=lambda x: (x["finish_date"] or "9999-99-99", x["start_date"] or "9999-99-99", x["id"]),
    )
    first_completed = completed_by_finish[0] if completed_by_finish else None
    last_completed = completed_by_finish[-1] if completed_by_finish else None

    binge_candidates = [
        x for x in completed
        if x["eps_watched"] >= 10 and x["days_span"] is not None and x["days_span"] >= 1
    ]
    binge_candidates.sort(key=lambda x: (x["days_span"], -x["eps_watched"], -(x["score"] or 0)))
    fastest_binges = binge_candidates[:4]

    journey_candidates = [
        x for x in completed if x["days_span"] is not None and x["days_span"] >= 1
    ]
    journey_candidates.sort(key=lambda x: (-x["days_span"], -x["eps_watched"]))
    longest_journeys = journey_candidates[:4]

    top_rated = sorted(
        [x for x in completed if x["score"] is not None],
        key=lambda x: (-x["score"], -(x["mal_mean"] or 0), -x["eps_watched"]),
    )[:6]

    with_diff = [x for x in completed if x["score_diff"] is not None]
    with_diff.sort(key=lambda x: x["score_diff"])
    most_critical = with_diff[:3]
    most_generous = list(reversed(with_diff[-3:])) if with_diff else []

    summary = {
        "total_in_year": len(items),
        "completed_in_year": len(completed),
        "in_progress": len(in_progress),
        "total_episodes": total_episodes,
        "total_hours": total_hours,
        "total_days": total_days,
        "mean_score": mean_score,
        "mal_mean_score": mal_mean_score,
        "active_months_count": active_months_count,
        "peak_month": {
            "month": peak_month_obj["month"],
            "label": peak_month_obj["label"],
            "completed_count": peak_month_obj["completed_count"],
            "episodes": peak_month_obj["episodes"],
        },
        "movies_count": media_types.get("movie", 0),
        "tv_count": media_types.get("tv", 0),
        "rewatched_count": rewatched_count,
    }

    persona = _build_persona(summary, top_genres, top_studios, fastest_binges, target_year)
    achievements = _build_achievements(
        summary, top_studios, fastest_binges, longest_journeys, target_year
    )

    return {
        "user": {
            "id": user.id,
            "name": user.name,
            "picture": user.picture,
        },
        "year": target_year,
        "available_years": available_years,
        "summary": summary,
        "monthly": monthly,
        "score_distribution": score_distribution,
        "top_genres": top_genres,
        "top_studios": top_studios,
        "media_types": media_types,
        "persona": persona,
        "achievements": achievements,
        "highlights": {
            "first_completed": first_completed,
            "last_completed": last_completed,
            "fastest_binges": fastest_binges,
            "longest_journeys": longest_journeys,
            "top_rated": top_rated,
            "most_critical": most_critical,
            "most_generous": most_generous,
            "in_progress_items": in_progress,
        },
        "items": items,
    }


def _extract_available_years(rows: List[tuple]) -> List[int]:
    years = set()
    for ua, _ in rows:
        if ua.start_date:
            years.add(ua.start_date.year)
        if ua.finish_date:
            years.add(ua.finish_date.year)
    return sorted(years, reverse=True)


@router.get("/user/{username}/retrospective")
def get_user_retrospective(
    username: str,
    year: Optional[int] = Query(None, ge=2000, le=2100, description="Ano da retrospectiva"),
    db: Session = Depends(get_db),
):
    """
    Gera a retrospectiva anual (estilo Spotify Wrapped + Steam Replay) de qualquer usuário
    usando start_date, finish_date, notas e metadados do banco PostgreSQL.
    """
    clean_name = username.strip().lower()
    user = db.query(User).filter(func.lower(User.name) == clean_name).first()
    if not user:
        raise HTTPException(
            status_code=404,
            detail=f"Usuário '{username}' não encontrado no banco de dados. Realize a sincronização primeiro.",
        )

    rows = (
        db.query(UserAnime, Anime)
        .join(Anime, UserAnime.anime_id == Anime.id)
        .filter(UserAnime.user_id == user.id)
        .all()
    )

    available_years = _extract_available_years(rows)
    target_year = year or (available_years[0] if available_years else datetime.now().year)

    return _compute_user_year_payload(user, rows, target_year, available_years)


@router.get("/retrospective/duo")
def get_duo_retrospective(
    user1: str = Query(..., description="Primeiro usuário"),
    user2: str = Query(..., description="Segundo usuário"),
    year: int = Query(2026, ge=2000, le=2100, description="Ano da retrospectiva"),
    db: Session = Depends(get_db),
):
    """
    Compara a retrospectiva de um ano específico entre dois usuários cadastrados no AniMind.
    """
    u1_name = user1.strip().lower()
    u2_name = user2.strip().lower()

    u1 = db.query(User).filter(func.lower(User.name) == u1_name).first()
    if not u1:
        raise HTTPException(status_code=404, detail=f"Usuário '{user1}' não encontrado.")

    u2 = db.query(User).filter(func.lower(User.name) == u2_name).first()
    if not u2:
        raise HTTPException(status_code=404, detail=f"Usuário '{user2}' não encontrado.")

    rows1 = (
        db.query(UserAnime, Anime)
        .join(Anime, UserAnime.anime_id == Anime.id)
        .filter(UserAnime.user_id == u1.id)
        .all()
    )
    rows2 = (
        db.query(UserAnime, Anime)
        .join(Anime, UserAnime.anime_id == Anime.id)
        .filter(UserAnime.user_id == u2.id)
        .all()
    )

    years1 = _extract_available_years(rows1)
    years2 = _extract_available_years(rows2)
    available_years = sorted(set(years1) | set(years2), reverse=True)

    payload1 = _compute_user_year_payload(u1, rows1, year, years1)
    payload2 = _compute_user_year_payload(u2, rows2, year, years2)

    map1 = {item["id"]: item for item in payload1["items"]}
    map2 = {item["id"]: item for item in payload2["items"]}
    shared_ids = sorted(set(map1.keys()) & set(map2.keys()))

    shared_items = []
    diffs = []
    exact_matches = 0
    unanimous_top = []

    for aid in shared_ids:
        a = map1[aid]
        b = map2[aid]
        s1 = a["score"]
        s2 = b["score"]
        abs_diff = abs(s1 - s2) if (s1 is not None and s2 is not None) else None
        if abs_diff is not None:
            diffs.append(abs_diff)
            if abs_diff == 0:
                exact_matches += 1
            if s1 >= 9 and s2 >= 9:
                unanimous_top.append({
                    "id": aid,
                    "title": a["title"],
                    "main_picture": a["main_picture"],
                    "u1_score": s1,
                    "u2_score": s2,
                })

        shared_items.append({
            "id": aid,
            "title": a["title"],
            "main_picture": a["main_picture"],
            "media_type": a["media_type"],
            "studio": a["studio"],
            "mal_mean": a["mal_mean"],
            "u1_score": s1,
            "u1_status": a["status"],
            "u1_finish": a["finish_date"],
            "u2_score": s2,
            "u2_status": b["status"],
            "u2_finish": b["finish_date"],
            "abs_diff": abs_diff,
        })

    shared_items.sort(
        key=lambda x: (-(x["u1_score"] or 0) - (x["u2_score"] or 0), x["title"])
    )
    both_scored_count = len(diffs)
    exact_match_pct = round((exact_matches / both_scored_count) * 100, 1) if both_scored_count else 0.0
    avg_diff = round(sum(diffs) / both_scored_count, 2) if both_scored_count else 0.0
    compatibility_score = (
        round(max(0.0, (1.0 - (avg_diff / 10.0))) * 100, 1)
        if both_scored_count
        else None
    )

    biggest_divergence = sorted(
        [x for x in shared_items if x["abs_diff"] is not None],
        key=lambda x: (-x["abs_diff"], x["title"]),
    )[:3]

    return {
        "year": year,
        "available_years": available_years,
        "user1": {
            "name": u1.name,
            "picture": u1.picture,
            "summary": payload1["summary"],
        },
        "user2": {
            "name": u2.name,
            "picture": u2.picture,
            "summary": payload2["summary"],
        },
        "shared_count": len(shared_items),
        "both_scored_count": both_scored_count,
        "exact_match_count": exact_matches,
        "exact_match_pct": exact_match_pct,
        "avg_diff": avg_diff,
        "compatibility_score": compatibility_score,
        "unanimous_top": unanimous_top,
        "biggest_divergence": biggest_divergence,
        "shared_items": shared_items,
    }
