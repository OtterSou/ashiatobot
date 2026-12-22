import unittest
from unittest.mock import AsyncMock, MagicMock, call, patch

import main


def response(data):
    context = MagicMock()
    context.__aenter__.return_value.json = AsyncMock(return_value=data)
    return context


class BotTests(unittest.IsolatedAsyncioTestCase):
    async def test_feed(self):
        send = AsyncMock()
        old = {1: {"content": "old"}}
        latest = {3: {"content": "third"}, 2: {"content": "second"}, **old}
        feed = main.Feed(AsyncMock(side_effect=[old, latest, latest]), send)
        await feed.poll()
        send.assert_not_awaited()
        await feed.poll()
        await feed.poll()
        self.assertEqual(send.await_args_list, [call(content="second"), call(content="third")])

    async def test_once(self):
        callback = AsyncMock()
        await main.schedule(callback, None)
        callback.assert_awaited_once_with()

    async def test_cron(self):
        start = main.datetime(2026, 1, 1, 12, 0, 59, tzinfo=main.JST)
        due = start + main.timedelta(seconds=1)
        callback = AsyncMock(side_effect=[None, main.asyncio.CancelledError])
        with patch("main.datetime") as clock, patch("main.asyncio.sleep") as sleep:
            clock.now.side_effect = [start, start, due, due]
            # croniter needs a real datetime class for its return type.
            with patch("main.croniter") as cron:
                cron.return_value.get_next.return_value = due
                with self.assertRaises(main.asyncio.CancelledError):
                    await main.schedule(callback, "1 * * * *")
            sleep.assert_awaited_once_with(1)
            self.assertEqual(callback.await_count, 2)

    def test_rules_and_stream(self):
        from xdk.stream.models import GetRulesResponse, PostsResponse, UpdateRulesResponse

        client = main.xdk.Client(bearer_token="test", timeout=30)
        stream = client.stream
        stream.get_rules = MagicMock(return_value=[
            GetRulesResponse(data=[{"id": "1"}]), GetRulesResponse(data=[{"id": "2"}])
        ])
        stream.update_rules = MagicMock(return_value=UpdateRulesResponse())
        stream.posts = MagicMock(return_value=[PostsResponse(data={"id": "123", "text": "RT"})])
        stopped = main.threading.Event()
        urls = []

        def publish(url):
            urls.append(url)
            stopped.set()

        with patch("main.xdk.Client", return_value=client):
            main.read_x("test", ["Blue_ArchiveJP"], publish, stopped)
        changes = [c.kwargs["body"].model_dump(exclude_none=True)
                   for c in stream.update_rules.call_args_list]
        self.assertEqual(changes, [
            {"delete": {"ids": ["1", "2"]}},
            {"add": [{"value": "from:Blue_ArchiveJP"}]},
        ])
        self.assertEqual(urls, ["https://x.com/i/status/123"])

    async def test_youtube(self):
        session = MagicMock()
        session.get.return_value = response({"items": [{"contentDetails": {"videoId": "abc"}}]})
        items = await main.videos(session, "UCmgf8DJrAXFnU7j3u0kklUQ", "key")
        self.assertEqual(items["abc"]["content"], "https://www.youtube.com/watch?v=abc")
        session.get.assert_called_once_with(
            f"{main.YOUTUBE}/playlistItems", headers={"X-Goog-Api-Key": "key"},
            params={"part": "contentDetails", "playlistId": "UUmgf8DJrAXFnU7j3u0kklUQ",
                    "maxResults": 10},
        )

    def test_embed(self):
        embed = main.news_embed(dict(id=12, summary="記事", publishTime=0,
                                     content='<img src="https://a.jp/1"><img src="https://a.jp/2">'))
        self.assertEqual(embed.title, "記事")
        self.assertEqual(embed.url, "https://bluearchive.jp/news/newsJump/12")
        self.assertEqual(embed.image.url, "https://a.jp/1")
        self.assertNotIn("footer", embed.to_dict())
        self.assertEqual(embed.timestamp.timestamp(), 0)
