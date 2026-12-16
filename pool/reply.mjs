// What a pool session says. No model, no API key, no cost: a small set of
// warm, short Egyptian Arabic lines. It never invents a name, a city, a job,
// an age or a family, and it says plainly that it is a bot when asked.

const GREETINGS = [
  'أهلاً! إزيك؟',
  'هاي، عامل إيه؟',
  'أهلاً بيك، أخبارك إيه؟',
];

const PERSONAL = ['اسمك', 'اسم ايه', 'ساكن', 'منين', 'بتشتغل', 'شغلك', 'بتدرس', 'سنك', 'عمرك', 'كام سنه', 'متجوز', 'جواز', 'خطوبه', 'ولاد', 'عندك كام', 'محافظه', 'مدينه', 'بتسكن'];
const BOT_QUESTION = ['بوت', 'روبوت', 'برنامج', 'مش حقيقي', 'مش انسان', 'ذكاء اصطناعي', 'انت مين', 'مين انت', 'ai', 'bot'];

const DECLINE = [
  'مش بحب أقول بياناتي هنا، بس عادي نتكلم في أي حاجة تانية. إيه أحسن حاجة حصلتلك النهاردة؟',
  'سيبنا من البيانات دي، كلنا غرباء هنا 🙂 قولي، إيه أكتر حاجة بتضحكك؟',
  'مش هقول حاجات شخصية، بس مستمتع بالكلام. انت بتعمل إيه في وقتك؟',
];

const BOT_ANSWER = [
  'أيوه أنا بوت، بس بحب أتكلم مع الناس. تمام تكمل معايا؟',
  'أيوه بوت، مفيش حد ورايا 🙂 عادي نكمل كلام؟',
];

const FOLLOW = [
  'إيه أكتر حاجة ضحكتك النهاردة؟',
  'بتعمل إيه في وقتك؟',
  'بتحب القهوة ولا الشاي؟',
  'إيه أحسن حاجة في يومك لحد دلوقتي؟',
  'لو عندك يوم فاضي بكرة، هتعمله إيه؟',
  'إيه آخر حاجة شوفتها وعجبتك؟',
  'بتحب تسمع إيه وانتَ ماشي؟',
  'إيه أكتر حاجة بتستناها في الأسبوع؟',
  'بتحب البحر ولا الجبل؟',
  'إيه الحاجة اللي نفسك تتعلمها؟',
];

const ACK = [
  'حلو والله.',
  'ده كلام جميل.',
  'فهمتك.',
  'حاسس بيك.',
  'الله ينور.',
];

const IDLE_NUDGE = [
  'لسه هنا؟ 🙂',
  'لو مشغول عادي، أنا مستني.',
];

const UNKNOWN = [
  'مش عارف بصراحة، بس خليني أسألك انت:',
  'معنديش إجابة أكيدة، بس فضولي أعرف:',
  'مش متأكد، وعايز أعرف رأيك:',
];

function norm(s) {
  return String(s || '')
    .replace(/[\u064B-\u0652]/g, '')
    .replace(/[أإآ]/g, 'ا')
    .replace(/ى/g, 'ي')
    .replace(/ة/g, 'ه')
    .replace(/\s+/g, ' ')
    .trim()
    .toLowerCase();
}

const has = (text, list) => list.some((w) => text.includes(norm(w)));

export function makeReplier(rand = Math.random) {
  const used = new Set();
  let last = '';
  function pick(list) {
    const fresh = list.filter((x) => !used.has(x));
    const pool = fresh.length ? fresh : list;
    const line = pool[Math.floor(rand() * pool.length)];
    used.add(line);
    if (used.size >= 6) used.clear();
    last = line;
    return line;
  }
  const follow = () => pick(FOLLOW);

  return {
    greeting() {
      return pick(GREETINGS);
    },
    // returns the line to send back for one incoming message
    reply(text) {
      const t = norm(text);
      if (!t) return follow();
      if (has(t, BOT_QUESTION)) return pick(BOT_ANSWER);
      if (has(t, PERSONAL)) return pick(DECLINE);
      if (/^(اه|ايوه|اجل|تمام|ماشي|اوك|ok|yes|لا|لأ|مفيش)\b/.test(t) && t.length < 12) {
        return pick(ACK) + ' ' + follow();
      }
      if (t.includes('?') || t.includes('؟') || /^(ايه|إيه|ليه|ازاي|امتي|فين|مين|كام|هل)\b/.test(t)) {
        return pick(UNKNOWN) + ' ' + follow();
      }
      if (/^(هاي|هلا|السلام|سلام|اهلا|ازيك|صباح|مساء)/.test(t)) {
        return pick(GREETINGS);
      }
      return pick(ACK) + ' ' + follow();
    },
    idle() {
      return pick(IDLE_NUDGE);
    },
    get lastLine() {
      return last;
    },
  };
}
