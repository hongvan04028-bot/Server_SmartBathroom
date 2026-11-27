import hashlib
import hmac
import unittest
from unittest.mock import AsyncMock
import test_mobile_music_sync as sync
from online_music_vendor.zing_provider import ZingProvider, signed_params, PUBLIC_SIGNING_KEY
from online_music_vendor.music_core import DemoError


def song(n):
    return dict(encodeId=f'ZP{n:06}', title='Tuyết Yêu Thương', artistsNames=f'Ca sĩ {n}', duration=200)


class PagedProvider(unittest.IsolatedAsyncioTestCase):
    async def test_more_than_nine_results_and_exact_selected_version(self):
        p = ZingProvider(None)
        p.api = AsyncMock(side_effect=[{'items': [song(n) for n in range(i, i+20)], 'total': 45}
                                      for i in (0, 20)] + [{'items': [song(n) for n in range(40, 45)], 'total': 45}])
        p.streaming = AsyncMock(return_value='https://test.zmdcdn.me/one.mp3')
        pages = [await p.search_page('Tuyết', n, 20) for n in (1, 2, 3)]
        self.assertEqual([len(v['songs']) for v in pages], [20, 20, 5])
        self.assertEqual([v['next_page'] for v in pages], [2, 3, None])
        self.assertEqual(len({r['zing_id'] for v in pages for r in v['songs']}), 45)
        p.api.assert_any_await('/api/v2/search', {'q': 'Tuyết', 'type': 'song', 'page': 2, 'count': 20})
        p.streaming.assert_not_awaited()
        track = await p.resolve_id('ZP000044')
        self.assertEqual(track['artist'], 'Ca sĩ 44')
        p.streaming.assert_awaited_once_with('ZP000044')

    async def test_filtering_bad_rows_does_not_lose_next_page(self):
        p = ZingProvider(None)
        p.api = AsyncMock(return_value={'items': [song(1), song(1), None, {'encodeId': 'bad'}, {'encodeId': 'ZP000002'}], 'hasMore': True, 'total': 15})
        value = await p.search_page('Tuyết', 1, 5)
        self.assertEqual(len(value['songs']), 1)
        self.assertEqual(value['next_page'], 2)

    async def test_empty_page_and_known_end_do_not_loop(self):
        p = ZingProvider(None)
        p.api = AsyncMock(side_effect=[{'items': [], 'hasMore': True}, {'items': [song(n) for n in range(20)], 'hasMore': False, 'total': 20}])
        self.assertFalse((await p.search_page('a'))['has_more'])
        self.assertFalse((await p.search_page('a'))['has_more'])

    async def test_fallback_is_explicit_and_never_fabricates_next_page(self):
        p = ZingProvider(None)
        p.api = AsyncMock(side_effect=[DemoError('ZING_API_ERROR', 'unavailable', 502), {'songs': [song(n) for n in range(9)]}])
        value = await p.search_page('a')
        self.assertEqual(len(value['songs']), 9)
        self.assertFalse(value['pagination_available'])
        self.assertIsNone(value['next_page'])
        self.assertTrue(value['notice'])
        p.api = AsyncMock(side_effect=DemoError('ZING_API_ERROR', 'unavailable', 502))
        with self.assertRaises(DemoError) as caught:
            await p.search_page('a', 2)
        self.assertEqual(caught.exception.code, 'SEARCH_PAGINATION_UNAVAILABLE')
        self.assertEqual(p.api.await_count, 1)

    async def test_rights_and_network_errors_are_not_hidden(self):
        for code in ['ZING_SUBSCRIPTION_REQUIRED', 'ZING_REGION_RESTRICTED', 'ZING_NETWORK_ERROR']:
            p = ZingProvider(None)
            p.api = AsyncMock(side_effect=DemoError(code, 'unavailable', 403))
            with self.assertRaises(DemoError) as caught:
                await p.search_page('a')
            self.assertEqual(caught.exception.code, code)
            self.assertEqual(p.api.await_count, 1)

    async def test_size_page_and_metadata_cache_are_bounded(self):
        p = ZingProvider(None)
        p.api = AsyncMock(return_value={'items': [song(n) for n in range(200)], 'hasMore': True})
        value = await p.search_page('a', 100, 50)
        self.assertEqual(len(value['songs']), 50)
        self.assertFalse(value['has_more'])
        self.assertTrue(value['notice'])
        for page, count in [(0, 20), (101, 20), (True, 20), (1, 0), (1, 51), (1, True)]:
            with self.assertRaises(DemoError):
                await p.search_page('a', page, count)
        for i in range(200):
            p._search_results([song(i)], 1)
        self.assertLessEqual(len(p.tracks), 128)

    def test_search_signature_uses_published_pagination_fields(self):
        # Published zingmp3-api-full-v2 1.0.11 hashSearchAll sequence.
        canonical = 'count=20ctime=1700000000page=2type=songversion=1.6.34'
        expected = hmac.new(PUBLIC_SIGNING_KEY, ('/api/v2/search' + hashlib.sha256(canonical.encode()).hexdigest()).encode(), hashlib.sha512).hexdigest()
        params = {'q': 'Tuyết', 'type': 'song', 'page': 2, 'count': 20}
        value = signed_params('/api/v2/search', params, now=1700000000)
        self.assertEqual(value['sig'], expected)
        self.assertNotEqual(value['sig'], signed_params('/api/v2/search', dict(params, page=3), now=1700000000)['sig'])


class PagedSearchHTTP(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = sync.MobileMusicSyncTests.asyncSetUp
    asyncTearDown = sync.MobileMusicSyncTests.asyncTearDown

    async def test_metadata_auth_and_no_audio_commands(self):
        value = {'songs': [{'zing_id': 'ZP000022', 'title': 'a', 'artist': 'b'}], 'page': 2, 'page_size': 20, 'total': 21, 'next_page': None, 'has_more': False, 'pagination_available': True, 'notice': ''}
        self.music.provider.search_page = AsyncMock(return_value=value)
        response = await self.client.get('/api/online-music/search?q=Tuyết&page=2&count=20', headers=self.headers)
        self.assertEqual(response.status, 200)
        self.assertEqual(await response.json(), {'query': 'Tuyết', **value})
        self.music.provider.search_page.assert_awaited_once_with('Tuyết', 2, 20)
        self.assertFalse(self.hub.gateway.messages)
        response = await self.client.get('/api/online-music/search?q=Tuyết&page=2')
        self.assertEqual(response.status, 401)

    async def test_invalid_params_fail_before_upstream(self):
        self.music.provider.search_page = AsyncMock()
        for suffix in ['page=0', 'page=-1', 'page=101', 'page=1.2', 'page=true', 'page=999999999999999999', 'count=0', 'count=51', 'count=1.5']:
            response = await self.client.get('/api/online-music/search?q=Tuyết&' + suffix, headers=self.headers)
            self.assertEqual(response.status, 400, suffix)
        self.music.provider.search_page.assert_not_awaited()
