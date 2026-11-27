import copy,json,tempfile,time,unittest
from pathlib import Path
from aiohttp.test_utils import TestClient,TestServer
from test_system import FakeStore,config,event
from face_bridge import Bridge,Outbox,create_app
from users import apply_user_edit

class AlreadyExists(Exception):pass
class Store(FakeStore):
 def create_user(self,uid,user,profile):
  if self.fail:raise OSError('offline')
  if 'users/'+uid in self.values or 'profiles/'+uid in self.values:raise AlreadyExists()
  self.values.update({'users/'+uid:copy.deepcopy(user),'profiles/'+uid:copy.deepcopy(profile)})
 def mutate_user(self,uid,change):
  if self.fail:raise OSError('offline')
  value=change(self.get('users/'+uid));self.values['users/'+uid]=copy.deepcopy(value);return value
 def delete_user(self,uid):
  if self.fail:raise OSError('offline')
  self.values.pop('users/'+uid,None);self.values.pop('profiles/'+uid,None)
 def list_users(self,limit=64):return [copy.deepcopy(v) for k,v in self.values.items() if k.startswith('users/')][:limit]

class UserSyncTests(unittest.IsolatedAsyncioTestCase):
 async def asyncSetUp(self):
  self.tmp=tempfile.TemporaryDirectory();self.store=Store();self.cfg=config();self.db=Path(self.tmp.name)/'events.sqlite3'
  self.bridge=Bridge(self.cfg,Outbox(self.db),self.store)
  self.client=TestClient(TestServer(create_app(self.bridge)));await self.client.start_server()
  self.headers={'X-API-Key':self.cfg['api_key']}
 async def asyncTearDown(self):await self.client.close();self.bridge.outbox.db.close();self.tmp.cleanup()
 def queue(self,**fields):return self.bridge.face_users.enqueue('TEST_SN',dict(enrollid=8,name='Ngọc Anh',record='PRIVATE_TEMPLATE',**fields))
 async def test_enrollment_creates_disabled_profile_without_a_session_or_command(self):
  self.queue();await self.bridge.sync_once()
  self.assertEqual(self.store.values['users/8']['user_id'],'8');self.assertFalse(self.store.values['profiles/8']['enabled'])
  self.assertNotIn('session',self.store.values);self.assertNotIn('command',self.store.values)
  self.assertNotIn('PRIVATE_TEMPLATE',''.join(self.bridge.outbox.db.iterdump())+json.dumps(self.store.values))
 async def test_retry_offline_preserves_pending_user_without_phantom_registration(self):
  self.store.fail=True;self.queue();await self.bridge.sync_once()
  self.assertNotIn('8',self.cfg['users']);self.assertTrue(self.bridge.face_users.pending_for('8'))
  self.store.fail=False;self.bridge.outbox.db.execute('UPDATE face_user_inbox SET retry_at=0');self.bridge.outbox.db.commit()
  await self.bridge.sync_once();self.assertIn('8',self.cfg['users'])
 async def test_duplicate_biometric_enrollments_preserve_saved_preferences(self):
  self.queue();await self.bridge.sync_once();self.store.values['profiles/8'].update(enabled=True,revision=3)
  self.queue(backupnum=20);self.queue(backupnum=50);await self.bridge.sync_once()
  self.assertEqual(self.store.values['profiles/8']['revision'],3)
  self.assertEqual(len([k for k in self.store.values if k.startswith('users/')]),1)
 async def test_app_metadata_edit_survives_later_device_import(self):
  self.queue();await self.bridge.sync_once()
  body={'user_id':'8','name':'Tên trên app','relationship':'family','request_id':'edit_1','metadata_revision':0}
  response=await self.client.post('/api/users/8',json=body,headers=self.headers);self.assertEqual(response.status,200)
  self.bridge.face_users.enqueue('TEST_SN',{'enrollid':8,'name':'Tên trên terminal'});await self.bridge.sync_once()
  self.assertEqual(self.cfg['users']['8']['name'],'Tên trên app')
  self.assertEqual((await self.client.post('/api/users/8',json=dict(body,name='stale',request_id='edit_2'),headers=self.headers)).status,409)
 async def test_synced_identity_reaches_fresh_face_session(self):
  self.queue();self.bridge.outbox.add(event(user='8'));await self.bridge.sync_once()
  self.assertEqual(self.store.values['session']['name'],'Ngọc Anh')
 async def test_api_key_and_live_user_revision_remain_required_and_visible(self):
  self.assertEqual((await self.client.get('/api/users')).status,401)
  self.queue();await self.bridge.sync_once()
  data=await (await self.client.get('/api/state?transport=lan',headers=self.headers)).json()
  self.assertGreater(data['users_revision'],0);self.assertEqual(data['face_sync']['pending'],0)
 async def test_delete_user_only_removes_target_and_tombstone_blocks_directory_resurrection(self):
  self.queue();self.bridge.face_users.enqueue('TEST_SN',dict(enrollid=9,name='Minh'))
  await self.bridge.sync_once();await self.bridge.sync_once()
  self.bridge.music_libraries.save('8',0,[{'zing_id':'Z123456','title':'Test Song','artist':'Singer','duration_ms':120000}])
  self.bridge.music_libraries.save('9',0,[{'zing_id':'Z987654','title':'Keep Song','artist':'Singer','duration_ms':120000}])
  resp=await self.client.delete('/api/users/8',headers=self.headers)
  self.assertEqual(resp.status,200)
  payload=await resp.json()
  self.assertTrue(payload['deleted']);self.assertEqual(payload['user_id'],'8');self.assertFalse(payload['face_device_deleted'])
  self.assertNotIn('users/8',self.store.values);self.assertNotIn('profiles/8',self.store.values);self.assertNotIn('8',self.cfg['users'])
  self.assertIn('users/9',self.store.values);self.assertIn('9',self.cfg['users'])
  self.assertEqual(self.bridge.music_libraries.get('8')['tracks'],[])
  self.assertEqual(len(self.bridge.music_libraries.get('9')['tracks']),1)
  # Directory re-sync must NOT resurrect a deleted user
  self.bridge.face_users.enqueue('TEST_SN',dict(enrollid=8,name='Ngọc Anh'),origin_event='directory');await self.bridge.sync_once()
  self.assertNotIn('users/8',self.store.values);self.assertNotIn('8',self.cfg['users'])
 async def test_optional_jpeg_avatar_synced_while_biometric_blob_rejected(self):
  import base64
  tiny_jpg=base64.b64encode(b'\xff\xd8\xff\xe0' + b'\x00'*80 + b'\xff\xd9').decode('ascii')
  self.bridge.face_users.enqueue('TEST_SN',dict(enrollid=10,name='Anh',record=tiny_jpg,backupnum=50));await self.bridge.sync_once()
  users=(await (await self.client.get('/api/users',headers=self.headers)).json())['users']
  u10=next(u for u in users if u['user_id']=='10')
  self.assertTrue(u10['has_avatar'])
  av=await self.client.get('/api/users/10/avatar',headers=self.headers)
  self.assertEqual(av.status,200)
  self.assertTrue((await av.json())['data_uri'].startswith('data:image/jpeg;base64,'))
  # Non-image biometric payload must NOT be stored as avatar
  self.bridge.face_users.enqueue('TEST_SN',dict(enrollid=11,name='Bình',record='NOT_AN_IMAGE_TEMPLATE',backupnum=50));await self.bridge.sync_once()
  av11=await self.client.get('/api/users/11/avatar',headers=self.headers)
  self.assertEqual(av11.status,200)
  av11_data=await av11.json()
  self.assertFalse(av11_data['has_avatar'])
  self.assertEqual(av11_data['data_uri'],'')
