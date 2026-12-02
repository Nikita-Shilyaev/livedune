"""Обновление витрин Livedune (Google Drive) инкрементами из API livedune.com.

Витрины (subs/posts/stories/audience) — потоковые данные, поэтому на каждом
прогоне запрашивается окно от последней даты, уже сохранённой в витрине (с
нахлестом назад — свой для каждой витрины, см. *_LOOKBACK_DAYS), до дня
запуска минус DATE_TO_LAG_DAYS: Livedune донасчитывает данные за последние
сутки не сразу. hashtags.csv — не отдельный источник, а производная от
posts.csv: пересчитывается целиком при каждом обновлении постов.

Логика окна и дедупликации не менялась при переходе на id вместо локальных
путей — только чтение/запись переехали на Google Drive API.
"""

import argparse
import io
import logging
import re
import sys
import time
from configparser import ConfigParser
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT_DIR))

import pandas as pd
import requests

from lib.drive_client import download_bytes, get_drive_service, update_file_bytes
from lib.pipeline_state import update_pipeline_state

CONFIG_PATH = PROJECT_DIR / "config.ini"

LAYER = "mart"

# нахлест назад от последней сохранённой даты витрины при запросе инкремента
SUBS_LOOKBACK_DAYS = 7
POSTS_LOOKBACK_DAYS = 7
STORIES_LOOKBACK_DAYS = 1
AUDIENCE_LOOKBACK_DAYS = 14

# Livedune донасчитывает данные за последние сутки не сразу
DATE_TO_LAG_DAYS = 2

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

config = ConfigParser()
config.read(CONFIG_PATH, encoding="utf-8")

CREDS_PATH = PROJECT_DIR / config["DRIVE_API"]["creds"]
TOKEN_PATH = PROJECT_DIR / config["DRIVE_API"]["token"]

LIVEDUNE_ACCOUNT_ID = config["LIVEDUNE"]["account_id"]
LIVEDUNE_TOKEN_PATH = PROJECT_DIR / config["LIVEDUNE"]["token_path"]

SUBS_MART_ID = config["MART"]["subs_id"]
POSTS_MART_ID = config["MART"]["posts_id"]
STORIES_MART_ID = config["MART"]["stories_id"]
AUDIENCE_MART_ID = config["MART"]["audience_id"]
HASHTAGS_MART_ID = config["MART"]["hashtags_id"]
PIPELINE_STATE_ID = config["PIPELINE_STATE"]["pipeline_state_id"]


def extract_hashtags(text):
    if pd.isna(text):
        return []
    tags = re.findall(r'#([A-Za-zА-Яа-яЁё0-9_]+)', str(text))
    return list(dict.fromkeys(tag.lower() for tag in tags))


def load_data_from_livedune(data: str, date_from: str, date_to: str) -> pd.DataFrame:
    endpoint_map = {
        "history": "history",
        "posts": "posts",
        "stories": "stories",
        "audience": "audience/all",
    }

    columns_map = {
        "history": ["created", "followers", "lost", "gained", "profile_views"],
        "posts": [
            "post_id",
            "created",
            "type",
            "url",
            "text",
            "reach_organic",
            "reach_ads",
            "likes",
            "comments",
            "saved",
            "ads_impressions",
            "ads_saved",
            "ads_likes",
            "ads_comments",
            "ads_spend",
            "categories",
        ],
        "stories": [
            "story_id",
            "created",
            "type",
            "image",
            "reach",
            "impressions",
            "replies",
            "taps_back",
            "taps_forward",
            "exits",
            "subscribers",
            "shares",
        ],
        "audience": ["created", "gender", "age", "subscribers"],
    }

    access_token = LIVEDUNE_TOKEN_PATH.read_text(encoding="utf-8").strip()

    url = f"https://api.livedune.com/accounts/{LIVEDUNE_ACCOUNT_ID}/{endpoint_map[data]}"
    params = {
        "access_token": access_token,
        "date_from": date_from,
        "date_to": date_to,
    }

    rows_all = []

    while True:
        response = requests.get(url, params=params, timeout=30)
        response.raise_for_status()

        payload = response.json()
        count = payload.get("count", 0)
        rows = payload.get("response", [])

        if count == 0:
            break

        for row in rows:
            if data == "history":
                rows_all.append({
                    "created": row.get("created"),
                    "followers": row.get("followers"),
                    "lost": row.get("lost"),
                    "gained": row.get("gained"),
                    "profile_views": row.get("profile_views"),
                })

            elif data == "posts":
                rows_all.append({
                    "post_id": row.get("post_id"),
                    "created": row.get("created"),
                    "type": row.get("type"),
                    "url": row.get("url"),
                    "text": row.get("text"),
                    "reach_organic": row.get("reach", {}).get("organic"),
                    "reach_ads": row.get("reach", {}).get("ads"),
                    "likes": row.get("reactions", {}).get("likes"),
                    "comments": row.get("reactions", {}).get("comments"),
                    "saved": row.get("reactions", {}).get("saved"),
                    "ads_impressions": row.get("ads", {}).get("impressions"),
                    "ads_saved": row.get("ads", {}).get("saved"),
                    "ads_likes": row.get("ads", {}).get("likes"),
                    "ads_comments": row.get("ads", {}).get("comments"),
                    "ads_spend": row.get("ads", {}).get("spend"),
                    "categories": row.get("categories", []),
                })

            elif data == "stories":
                rows_all.append({
                    "story_id": row.get("id"),
                    "created": row.get("created"),
                    "type": row.get("type"),
                    "image": row.get("image"),
                    "reach": row.get("reach", {}).get("total"),
                    "impressions": row.get("impressions", {}).get("total"),
                    "replies": row.get("actions", {}).get("replies"),
                    "taps_back": row.get("actions", {}).get("taps_back"),
                    "taps_forward": row.get("actions", {}).get("taps_forward"),
                    "exits": row.get("actions", {}).get("exits"),
                    "subscribers": row.get("actions", {}).get("subscribers"),
                    "shares": row.get("actions", {}).get("shares"),
                })

            elif data == "audience":
                created = row.get("created")
                all_data = row.get("all", {})

                for key, subscribers in all_data.items():
                    gender, age = key.split(".", 1)

                    rows_all.append({
                        "created": created,
                        "gender": gender,
                        "age": age,
                        "subscribers": subscribers
                    })

        # последняя страница: курсора нет или он не сдвинулся — иначе без
        # after (или с тем же after) снова запросили бы ту же страницу
        next_after = payload.get("after")
        if not next_after or next_after == params.get("after"):
            break
        params["after"] = next_after

    df = pd.DataFrame(rows_all, columns=columns_map[data])

    if not df.empty:
        df["created"] = pd.to_datetime(df["created"])

    return df


def main(ds_run=None) -> None:
    start_time = time.perf_counter()

    run_date = pd.to_datetime(ds_run).normalize() if ds_run else pd.Timestamp.today().normalize()
    date_to = (run_date - pd.Timedelta(days=DATE_TO_LAG_DAYS)).strftime("%Y-%m-%d")

    service = get_drive_service(CREDS_PATH, TOKEN_PATH)

    subs = pd.read_csv(download_bytes(service, SUBS_MART_ID))
    posts = pd.read_csv(download_bytes(service, POSTS_MART_ID))
    stories = pd.read_csv(download_bytes(service, STORIES_MART_ID))
    audience = pd.read_csv(download_bytes(service, AUDIENCE_MART_ID))

    subs["created"] = pd.to_datetime(subs["created"])
    posts["created"] = pd.to_datetime(posts["created"])
    stories["created"] = pd.to_datetime(stories["created"])
    audience["created"] = pd.to_datetime(audience["created"])

    max_subs_date = subs["created"].max().normalize()
    max_posts_date = posts["created"].max().normalize()
    max_stories_date = stories["created"].max().normalize()
    max_audience_date = audience["created"].max().normalize()

    subs_date_from = (max_subs_date - pd.Timedelta(days=SUBS_LOOKBACK_DAYS)).strftime("%Y-%m-%d")
    posts_date_from = (max_posts_date - pd.Timedelta(days=POSTS_LOOKBACK_DAYS)).strftime("%Y-%m-%d")
    stories_date_from = (max_stories_date - pd.Timedelta(days=STORIES_LOOKBACK_DAYS)).strftime("%Y-%m-%d")
    audience_date_from = (max_audience_date - pd.Timedelta(days=AUDIENCE_LOOKBACK_DAYS)).strftime("%Y-%m-%d")

    subs_increment = load_data_from_livedune("history", subs_date_from, date_to)
    posts_increment = load_data_from_livedune("posts", posts_date_from, date_to)
    stories_increment = load_data_from_livedune("stories", stories_date_from, date_to)
    audience_increment = load_data_from_livedune("audience", audience_date_from, date_to)

    if subs_increment.empty:
        logger.info(
            "Инкремент по подписчикам за период %s … %s пустой. Обновление не требуется.",
            subs_date_from,
            date_to,
        )
    else:
        subs_result = (
            pd.concat([subs, subs_increment], ignore_index=True)
            .drop_duplicates(subset=["created"], keep="last")
            .sort_values(by="created")
        )
        subs_result[["lost", "gained"]] = subs_result[["lost", "gained"]].fillna(0).astype(int)

        out = io.BytesIO()
        subs_result.to_csv(out, index=False)
        update_file_bytes(service, SUBS_MART_ID, out.getvalue(), "text/csv")
        update_pipeline_state(service, PIPELINE_STATE_ID, "livedune_subs", LAYER, date_to)

        logger.info(
            "Витрина подписчиков за период %s … %s успешно обновлена. Добавлено строк: %s.",
            subs_date_from,
            date_to,
            len(subs_increment),
        )

    if posts_increment.empty:
        logger.info(
            "Инкремент по постам за период %s … %s пустой. Обновление не требуется.",
            posts_date_from,
            date_to,
        )
    else:
        posts_result = (
            pd.concat([posts, posts_increment], ignore_index=True)
            .drop_duplicates(subset=["post_id"], keep="last")
            .sort_values(by="created")
        )

        out = io.BytesIO()
        posts_result.to_csv(out, index=False)
        update_file_bytes(service, POSTS_MART_ID, out.getvalue(), "text/csv")
        update_pipeline_state(service, PIPELINE_STATE_ID, "livedune_posts", LAYER, date_to)

        logger.info(
            "Витрина постов за период %s … %s успешно обновлена. Добавлено строк: %s.",
            posts_date_from,
            date_to,
            len(posts_increment),
        )

        hashtags = posts_result[["post_id", "text"]].copy()
        hashtags["hashtags"] = hashtags["text"].apply(extract_hashtags)

        hashtags_result = (
            hashtags[["post_id", "hashtags"]]
            .explode("hashtags")
            .dropna()
            .rename(columns={"hashtags": "hashtag"})
        )

        out = io.BytesIO()
        hashtags_result.to_csv(out, index=False)
        update_file_bytes(service, HASHTAGS_MART_ID, out.getvalue(), "text/csv")
        update_pipeline_state(service, PIPELINE_STATE_ID, "livedune_hashtags", LAYER, date_to)

        logger.info(
            "Витрина хэштегов пересчитана из постов за период %s … %s.",
            posts_date_from,
            date_to,
        )

    if stories_increment.empty:
        logger.info(
            "Инкремент по сторис за период %s … %s пустой. Обновление не требуется.",
            stories_date_from,
            date_to,
        )
    else:
        stories_result = (
            pd.concat([stories, stories_increment], ignore_index=True)
            .drop_duplicates(subset=["story_id"], keep="last")
            .sort_values(by="created")
        )

        out = io.BytesIO()
        stories_result.to_csv(out, index=False)
        update_file_bytes(service, STORIES_MART_ID, out.getvalue(), "text/csv")
        update_pipeline_state(service, PIPELINE_STATE_ID, "livedune_stories", LAYER, date_to)

        logger.info(
            "Витрина сторис за период %s … %s успешно обновлена. Добавлено строк: %s.",
            stories_date_from,
            date_to,
            len(stories_increment),
        )

    if audience_increment.empty:
        logger.info(
            "Инкремент по аудитории за период %s … %s пустой. Обновление не требуется.",
            audience_date_from,
            date_to,
        )
    else:
        audience_result = (
            pd.concat([audience, audience_increment], ignore_index=True)
            .drop_duplicates(subset=["created", "gender", "age"], keep="last")
            .sort_values(by=["created", "gender"])
        )

        out = io.BytesIO()
        audience_result.to_csv(out, index=False)
        update_file_bytes(service, AUDIENCE_MART_ID, out.getvalue(), "text/csv")
        update_pipeline_state(service, PIPELINE_STATE_ID, "livedune_audience", LAYER, date_to)

        logger.info(
            "Витрина аудитории за период %s … %s успешно обновлена. Добавлено строк: %s.",
            audience_date_from,
            date_to,
            len(audience_increment),
        )

    logger.info("Готово: обновление витрин Livedune за период по %s выполнено", date_to)

    elapsed = time.perf_counter() - start_time
    logger.info("Время выполнения: %.2f сек.", elapsed)


def parse_args():
    parser = argparse.ArgumentParser(
        description="Обновление витрин Livedune инкрементами из API livedune.com"
    )
    parser.add_argument(
        "--date",
        dest="ds_run",
        default=None,
        help=(
            "Дата запуска в формате YYYY-MM-DD (по умолчанию сегодня). "
            "Данные запрашиваются по эту дату минус %s дня(-ей)."
            % DATE_TO_LAG_DAYS
        ),
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    main(args.ds_run)
