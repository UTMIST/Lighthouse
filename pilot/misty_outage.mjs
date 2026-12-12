// Exercise Misty's recording and delivery orchestrators with local vendor doubles.
import assert from 'node:assert/strict';
import {pathToFileURL} from 'node:url';
import {setTimeout as delay} from 'node:timers/promises';

const [src, origin, id] = process.argv.slice(2);
const load = (path) => import(pathToFileURL(src + '/' + path));
const {createStopTracer} = await load('meeting/stopTrace.js');
const {createMeetingDelivery} = await load('meeting/meetingDelivery.js');
const {createMeetingSurface} = await load('meeting/meetingSurface.js');
const {createMeetingRecordClient} = await load('clients/meetingRecordClient.js');

async function post(path, data) {
  const response = await fetch(origin + path, {
    method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(data),
  });
  if (!response.ok) throw Error('local receiver returned ' + response.status);
  return response.json();
}

let rejected = 0;
let draining = false;
let recoveredDrops = 0;
const beginTrace = createStopTracer({write(line, done) {
  draining = true;
  const event = JSON.parse(line);
  post('/v1/logs', event).then(
    () => { recoveredDrops += event.dropped_before; draining = false; done(); },
    (error) => { rejected++; draining = false; done(error); },
  );
}});
const records = createMeetingRecordClient({baseUrl: origin, apiKey: 'synthetic'});
let sends = 0;
const delivery = createMeetingDelivery({records, beginTrace, post: async (saved) => {
  assert.equal(saved.persistence_status, 'saved');
  assert.ok(saved.doc_id);
  sends++;
  return 'synthetic-receipt';
}});
const meeting = createMeetingSurface({
  genId: () => id, beginTrace, deliverRecord: delivery.deliver,
  meetingClient: {
    openStream: () => ({endAudio() {}, close() {}}),
    stop: (_, data) => post('/finalize', data),
  },
  makeRecorder: () => ({start() {}, stop() {}}), poster: async () => ({status: 'posted'}),
});
const started = await meeting.start({guildId: '1', voiceChannel: {id: '3'}, textChannel: {id: '2'},
                                     requesterId: '4', name: 'Synthetic recording', save: true});
assert.equal(started.status, 'recording');
assert.equal((await meeting.stop('1')).status, 'stopped');
assert.equal(sends, 1);
while (draining) await delay(5);
assert.ok(rejected > 0);
await post('/restore', {});
beginTrace(id).mark('stop.request');
while (draining) await delay(5);
assert.equal(recoveredDrops, rejected);
