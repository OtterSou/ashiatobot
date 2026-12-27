import asyncio
import logging
import os
import threading
import tomllib
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta, timezone
from functools import partial
from html.parser import HTMLParser
from pathlib import Path

import aiohttp
import discord
import xdk
from xdk.stream.models import UpdateRulesRequest
from croniter import croniter
from dotenv import load_dotenv

JST = timezone(timedelta(hours=9))
NEWS = "https://api-web.bluearchive.jp/api/news/list?typeId=0&pageNum=10&pageIndex=1"
YOUTUBE = "https://www.googleapis.com/youtube/v3"


async def schedule(callback: Callable[[], Awaitable[None]], cron: str | None):
    while True:
        now = datetime.now(JST)
        due = croniter(cron, now).get_next(datetime) if cron else None
        try:
            await callback()
        except Exception:
            logging.exception("更新処理に失敗しました")
        if due is None:
            return
        while datetime.now(JST) < due:
            await asyncio.sleep(1)


class Feed:
    def __init__(self, fetch, send):
        self.fetch = fetch
        self.send = send
        self.seen = None

    async def poll(self):
        items = await self.fetch()
        if self.seen is None:
            self.seen = set(items)
            return
        for key, message in reversed(items.items()):
            if key not in self.seen:
                await self.send(**message)
                self.seen.add(key)


class FirstImage(HTMLParser):
    src = None

    def handle_starttag(self, tag, attrs):
        if tag == "img" and not self.src:
            self.src = dict(attrs).get("src")


def news_embed(row):
    embed = discord.Embed(
        title=row["summary"],
        url=f"https://bluearchive.jp/news/newsJump/{row['id']}",
    )
    parser = FirstImage()
    parser.feed(row["content"])
    if parser.src:
        embed.set_image(url=parser.src)
    embed.timestamp = datetime.fromtimestamp(row["publishTime"] / 1000, JST)
    return embed


async def news(session):
    async with session.get(NEWS) as response:
        data = await response.json()
    if not data["meta"]["ok"]:
        raise ValueError(data["meta"]["err"])
    return {row["id"]: {"embed": news_embed(row)} for row in data["data"]["rows"]}


async def videos(session, channel_id, api_key):
    headers = {"X-Goog-Api-Key": api_key}
    if not channel_id.startswith("UC"):
        raise ValueError(f"Invalid YouTube channel ID: {channel_id}")
    playlist = "UU" + channel_id[2:]
    async with session.get(
        f"{YOUTUBE}/playlistItems", headers=headers,
        params={"part": "contentDetails", "playlistId": playlist, "maxResults": 10},
    ) as response:
        items = (await response.json())["items"]
    ids = (item["contentDetails"]["videoId"] for item in items)
    return {vid: {"content": f"https://youtu.be/{vid}"} for vid in ids}


def reset_rules(stream, x_filter):
    ids = []
    for page in stream.get_rules():
        if page.errors:
            raise ValueError(page.errors)
        ids.extend(rule.id for rule in page.data or [])

    changes = []
    if ids:
        changes.append(UpdateRulesRequest(delete={"ids": ids}))
    changes.append(UpdateRulesRequest(add=[{"value": x_filter}]))
    for change in changes:
        result = stream.update_rules(body=change)
        if result.errors:
            raise ValueError(result.errors)


def read_x(token, x_filter, publish, stopped):
    client = xdk.Client(bearer_token=token, timeout=30)
    configured = False
    delay = 5
    while not stopped.is_set():
        try:
            if not configured:
                reset_rules(client.stream, x_filter)
                configured = True
            for event in client.stream.posts(
                tweet_fields=["referenced_tweets"],
                stream_config=xdk.StreamConfig(idle_timeout=90),
            ):
                if stopped.is_set():
                    return
                if event.data and event.data.id:
                    delay = 5
                    # xdk models referenced_posts, while X v2 can return referenced_tweets.
                    data = event.data.model_dump(include={"referenced_posts", "referenced_tweets"})
                    references = data.get("referenced_posts") or data.get("referenced_tweets") or []
                    post_id = event.data.id
                    for reference in references:
                        if reference.get("type") == "retweeted" and reference.get("id"):
                            post_id = reference["id"]
                            break
                    publish(f"https://fixupx.com/i/status/{post_id}")
                elif event.errors:
                    logging.warning("X stream: %s", event.errors)
        except Exception:
            logging.exception("X に再接続します")
        stopped.wait(delay)
        delay = min(delay * 2, 900)


async def watch_x(token, x_filter, send):
    # xdk の同期ストリームは無期限に待機するため専用スレッドで受信する。
    loop = asyncio.get_running_loop()
    queue = asyncio.Queue()
    stopped = threading.Event()
    publish = partial(loop.call_soon_threadsafe, queue.put_nowait)
    threading.Thread(
        target=read_x, args=(token, x_filter, publish, stopped), daemon=True
    ).start()
    try:
        while True:
            url = await queue.get()
            try:
                await send(content=url)
            except discord.HTTPException:
                logging.exception("X の投稿を送信できませんでした")
    finally:
        stopped.set()


async def monitor(send, settings, token):
    if settings["X_FILTER"]:
        stream = partial(watch_x, token, settings["X_FILTER"], send)
        await schedule(stream, None)


def main():
    logging.basicConfig(level=logging.INFO)
    root = Path(__file__).parent
    load_dotenv(root / ".env")
    settings = tomllib.loads((root / "settings.toml").read_text(encoding="utf-8"))
    client = discord.Client(intents=discord.Intents.none())
    channel = client.get_partial_messageable(int(os.environ["DISCORD_CHANNEL_ID"]))
    owner_id = int(os.environ["DISCORD_OWNER_ID"])
    token = os.environ["X_BEARER_TOKEN"]
    task = None

    @client.event
    async def on_ready():
        nonlocal task
        if task is not None:
            return
        task = asyncio.create_task(monitor(channel.send, settings, token))
        try:
            owner = await client.fetch_user(owner_id)
            await owner.send("ready")
        except discord.HTTPException:
            logging.exception("オーナーに起動通知を送信できませんでした")

    client.run(os.environ["DISCORD_BOT_TOKEN"])


if __name__ == "__main__":
    main()
