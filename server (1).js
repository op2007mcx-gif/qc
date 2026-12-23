const express = require('express');
const app = express();
const http = require('http').createServer(app);
const io = require('socket.io')(http, { maxHttpBufferSize: 1e4 });
app.get('/', (req, res) => res.sendFile(__dirname + '/index.html'));

const TEAMS = ['스코시즘', '포더모어', '싸이코드'];
const posts = new Map(); // 글쓴이 id -> 글
let queue = [];

const str = (v, n) => String(v || '').trim().slice(0, n);
const mask = t => t.replace(/@\s*[\w.]*[a-z][\w.]*/gi, '@***');
const sock = id => io.sockets.sockets.get(id);
const sendPosts = () => io.emit('posts', [...posts.values()].map(({ asked, ...p }) => p));
const profile = (s, d) => Object.assign(s.data, {
  name: mask(str(d.nick, 10)) || '익명',
  team: TEAMS.includes(d.team) ? d.team : TEAMS[0],
  pick: str(d.pick, 20) || '올팬'
});
function tooFast(s, key, ms) {
  const now = Date.now();
  if (now - (s.data[key] || 0) < ms) return true;
  s.data[key] = now;
  return false;
}
function leave(s) {
  queue = queue.filter(id => id !== s.id);
  const p = sock(s.data.partner);
  s.data.partner = null;
  if (p) { p.data.partner = null; p.emit('left'); }
}
function pair(a, b, topic) {
  leave(a); leave(b);
  a.data.partner = b.id; b.data.partner = a.id;
  a.data.history = b.data.history = [];
  posts.delete(a.id); posts.delete(b.id);
  a.emit('paired', { name: b.data.name, topic });
  b.emit('paired', { name: a.data.name, topic });
  sendPosts();
}

io.on('connection', s => {
  sendPosts();
  s.on('find', d => {
    leave(s); profile(s, d || {});
    const waiting = queue.map(sock).filter(Boolean);
    const other = waiting.find(o => o.data.team === s.data.team && o.data.pick === s.data.pick) ||
      waiting.find(o => o.data.team === s.data.team) || waiting[0];
    if (other) pair(s, other, '입덕한 계기는?');
    else queue.push(s.id);
  });
  s.on('msg', (text, cb) => {
    const p = sock(s.data.partner), t = str(text, 300);
    if (!p || !t || typeof cb !== 'function' || tooFast(s, 'lastMsg', 500)) return;
    s.data.history.push(s.id + ': ' + t);
    if (s.data.history.length > 20) s.data.history.shift();
    p.emit('msg', t); cb(t);
  });
  s.on('leave', () => leave(s));
  s.on('report', () => {
    if (!s.data.partner) return;
    console.log('[신고]', new Date().toISOString(), s.id, '->', s.data.partner, s.data.history);
    leave(s);
  });
  s.on('post', d => {
    d = d || {};
    const topic = str(d.topic, 40);
    if (!topic || tooFast(s, 'lastPost', 5000)) return s.emit('note', '내용을 확인하고 잠시 뒤에 올려 주세요.');
    if (/https?:|www\.|\.com/i.test(topic)) return s.emit('note', '링크는 올릴 수 없어요.');
    profile(s, d);
    posts.set(s.id, { id: s.id, tag: s.data.team + ' ' + s.data.pick, text: mask(topic), asked: new Set() });
    sendPosts();
  });
  s.on('unpost', () => { posts.delete(s.id); sendPosts(); });
  s.on('request', d => {
    d = d || {};
    const post = posts.get(d.id);
    if (!post || d.id === s.id || post.asked.has(s.id)) return;
    s.data.name = mask(str(d.nick, 10)) || '익명';
    post.asked.add(s.id);
    sock(d.id)?.emit('asked', { id: s.id, name: s.data.name });
  });
  s.on('answer', d => {
    d = d || {};
    const post = posts.get(s.id), o = sock(d.id);
    if (!post || !post.asked.has(d.id)) return;
    if (!o) return s.emit('note', '상대가 나갔어요.');
    if (!d.ok) return o.emit('declined', s.id);
    if (o.data.partner) return s.emit('note', '상대가 지금 다른 대화 중이에요.');
    pair(s, o, post.text);
  });
  s.on('disconnect', () => { leave(s); posts.delete(s.id); sendPosts(); });
});

http.listen(process.env.PORT || 3000, () => console.log('서버 실행 중'));
