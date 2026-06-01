import logging
import re
import time
from datetime import datetime, timedelta
from pathlib import Path

import requests
import pandas as pd


BASE_SUBS_PATH = Path("G:/Общие диски/12. DATA/Data/processed/datamarts/Livedune/subs.csv")
BASE_POSTS_PATH = Path("G:/Общие диски/12. DATA/Data/processed/datamarts/Livedune/posts.csv")
BASE_STORIES_PATH = Path("G:/Общие диски/12. DATA/Data/processed/datamarts/Livedune/stories.csv")
BASE_AUDIENCE_PATH = Path("G:/Общие диски/12. DATA/Data/processed/datamarts/Livedune/audience.csv")
HASHTAGS_PATH = Path("G:/Общие диски/12. DATA/Data/processed/datamarts/Livedune/hashtags.csv")


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)


def extract_hashtags(text):
    if pd.isna(text):
        return []
    tags = re.findall(r'#([A-Za-zА-Яа-яЁё0-9_]+)', str(text))
    return list(dict.fromkeys(tag.lower() for tag in tags))


def load_data_from_livedune(data: str, date_from: str, date_to: str) -> pd.DataFrame:
    ACCOUNT_ID = "2289148"
    TOKEN_PATH = "D:/Загрузки (диск D)/КЮ/ETL/Livedune/token.txt"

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

    with open(TOKEN_PATH, "r", encoding="utf-8") as file:
        access_token = file.read().strip()

    url = f"https://api.livedune.com/accounts/{ACCOUNT_ID}/{endpoint_map[data]}"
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


        params["after"] = payload.get("after")

    df = pd.DataFrame(rows_all, columns=columns_map[data])

    if not df.empty:
        df["created"] = pd.to_datetime(df["created"])

    return df


def main() -> None:
    start_time = time.perf_counter()

    DATE_TO = (datetime.now() - timedelta(days=2)).strftime("%Y-%m-%d")

    subs = pd.read_csv(BASE_SUBS_PATH)
    posts = pd.read_csv(BASE_POSTS_PATH)
    stories = pd.read_csv(BASE_STORIES_PATH)
    audience = pd.read_csv(BASE_AUDIENCE_PATH)

    subs["created"] = pd.to_datetime(subs["created"])
    posts["created"] = pd.to_datetime(posts["created"])
    stories["created"] = pd.to_datetime(stories["created"])
    audience["created"] = pd.to_datetime(audience["created"])

    max_subs_date = subs["created"].max().normalize()
    max_posts_date = posts["created"].max().normalize()
    max_stories_date = stories["created"].max().normalize()
    max_audience_date = audience["created"].max().normalize()

    subs_date_from = (max_subs_date - timedelta(days=7)).strftime("%Y-%m-%d")
    posts_date_from = (max_posts_date - timedelta(days=7)).strftime("%Y-%m-%d")
    stories_date_from = (max_stories_date - timedelta(days=1)).strftime("%Y-%m-%d")
    audience_date_from = (max_audience_date - timedelta(days=60)).strftime("%Y-%m-%d")

    subs_increment = load_data_from_livedune("history", subs_date_from, DATE_TO)
    posts_increment = load_data_from_livedune("posts", posts_date_from, DATE_TO)
    stories_increment = load_data_from_livedune("stories", stories_date_from, DATE_TO)
    audience_increment = load_data_from_livedune("audience", audience_date_from, DATE_TO)

    if subs_increment.empty:
        logging.info("Инкремент по подписчикам пустой. Обновление не требуется.")
    else:
        subs_result = (
            pd.concat([subs, subs_increment], ignore_index=True)
            .drop_duplicates(subset=["created"], keep="last")
            .sort_values(by="created")
        )
        subs_result[["lost", "gained"]] = subs_result[["lost", "gained"]].fillna(0).astype(int)
        subs_result.to_csv(BASE_SUBS_PATH, index=False)

        logging.info(
            "Файл с историей подписчиков успешно обновлен. Добавлено строк: %s.",
            len(subs_increment),
        )

    if posts_increment.empty:
        logging.info("Инкремент по постам пустой. Обновление не требуется.")
    else:
        posts_result = (
            pd.concat([posts, posts_increment], ignore_index=True)
            .drop_duplicates(subset=["post_id"], keep="last")
            .sort_values(by="created")
        )
        posts_result.to_csv(BASE_POSTS_PATH, index=False)

        logging.info(
            "Файл с постами успешно обновлен. Добавлено строк: %s.",
            len(posts_increment),
        )

        hashtags = (
            posts_result[["post_id", "text"]]
            .copy()
        )

        hashtags["hashtags"] = hashtags["text"].apply(extract_hashtags)

        hashtags_result = (
            hashtags[["post_id", "hashtags"]]
            .explode("hashtags")
            .dropna()
            .rename(columns={"hashtags": "hashtag"})
        )
        hashtags_result.to_csv(HASHTAGS_PATH, index=False)

        logging.info(
            "Файл с хэштегами успешно обновлен."
        )

    if stories_increment.empty:
        logging.info("Инкремент по сторис пустой. Обновление не требуется.")
    else:
        stories_result = (
            pd.concat([stories, stories_increment], ignore_index=True)
            .drop_duplicates(subset=["story_id"], keep="last")
            .sort_values(by="created")
        )
        stories_result.to_csv(BASE_STORIES_PATH, index=False)

        logging.info(
            "Файл со сторис успешно обновлен. Добавлено строк: %s.",
            len(stories_increment),
        )
    
    if audience_increment.empty:
        logging.info("Инкремент по аудитории пустой. Обновление не требуется.")
    else:
        audience_result = (
            pd.concat([audience, audience_increment], ignore_index=True)
            .drop_duplicates(subset=["created", "gender", "age"], keep="last")
            .sort_values(by=["created", "gender"])
        )
        audience_result.to_csv(BASE_AUDIENCE_PATH, index=False)

        logging.info(
            "Файл с аудиторией успешно обновлен. Добавлено строк: %s.",
            len(audience_increment),
        )


    elapsed = time.perf_counter() - start_time
    logging.info(
        "Время выполнения: %.2f сек.", elapsed
    )


if __name__ == "__main__":
    main()
