const theme = document.querySelector('#theme');
theme.hidden = false;
theme.onclick = () => {
  const root = document.documentElement;
  root.dataset.theme = root.dataset.theme === 'light' ? 'dark' : 'light';
  try { localStorage.setItem('kaf.theme', root.dataset.theme); } catch {}
};

const switcher = document.querySelector('.switcher');
if (switcher) {
  switcher.hidden = false;
  const buttons = switcher.querySelectorAll('button');
  for (const button of buttons) {
    button.onclick = () => {
      for (const tab of buttons) {
        tab.setAttribute('aria-pressed', tab === button);
        document.getElementById(tab.getAttribute('aria-controls')).hidden = tab !== button;
      }
    };
  }
}

// A console transcript contains prompts and output. Copy the commands only.
const notice = document.querySelector('#notice');
let timer;
for (const code of document.querySelectorAll('pre > code:is(.language-console, .language-sh, .language-powershell, .language-yaml)')) {
  const pre = code.parentElement;
  const consoleBlock = code.classList.contains('language-console');
  const text = consoleBlock ? code.textContent.split('\n').filter(line => line.startsWith('$ '))
    .map(line => line.slice(2)).join('\n') : code.textContent.trimEnd();
  if (!text || !navigator.clipboard) continue;
  const snippet = document.createElement('div');
  snippet.className = 'snippet';
  const button = document.querySelector('#copy').content.firstElementChild.cloneNode(true);
  button.title = code.classList.contains('language-yaml') ? 'Copy YAML' : text.includes('\n') ? 'Copy commands' : 'Copy command';
  button.setAttribute('aria-label', button.title);
  pre.replaceWith(snippet);
  snippet.append(pre, button);
  button.onclick = async () => {
    try {
      await navigator.clipboard.writeText(text);
      notice.textContent = 'Copied';
    } catch {
      notice.textContent = 'Clipboard unavailable. Select the text to copy it.';
    }
    clearTimeout(timer);
    timer = setTimeout(() => { notice.textContent = ''; }, 2200);
  };
}

// Keep long transcripts and compatibility tables reachable with the arrow keys
// without adding a tab stop to every short example.
const scrollAreas = document.querySelectorAll('article pre, article table');
function enableKeyboardScrolling() {
  for (const area of scrollAreas) {
    if (area.scrollWidth > area.clientWidth) area.tabIndex = 0;
    else area.removeAttribute('tabindex');
  }
}
document.fonts.ready.then(enableKeyboardScrolling);
window.addEventListener('resize', enableKeyboardScrolling);

const menu = document.querySelector('.docs details');
if (menu) {
  const mobile = matchMedia('(max-width: 880px)');
  const collapse = () => { menu.open = !mobile.matches; };
  collapse();
  mobile.addEventListener('change', collapse);
  const links = [...menu.querySelectorAll('a')].filter(a => a.pathname === location.pathname);
  for (const link of links) link.onclick = collapse;
  const headings = [...document.querySelectorAll('article :is(h1,h2,h3)')]
    .filter(h => links.some(a => a.hash === '#' + h.id));
  let current;
  function highlight() {
    const visible = h => h.getBoundingClientRect().top <= 130;
    const target = document.querySelector('article :target');
    const active = target && target.getBoundingClientRect().top >= 68 && target.getBoundingClientRect().top < innerHeight
      ? target : headings.findLast(visible) || headings[0];
    const link = links.find(a => a.hash === '#' + active?.id) || links.find(a => !a.hash);
    if (link === current) return;
    current?.removeAttribute('aria-current');
    current = link;
    current?.setAttribute('aria-current', 'location');
  }
  highlight();
  window.addEventListener('scroll', highlight, {passive: true});
  window.addEventListener('hashchange', highlight);
}

// Fetch the local section index only if a reader opens search.
const dialog = document.querySelector('dialog');
const input = dialog.querySelector('input');
const results = document.querySelector('#results');
const find = document.querySelector('#find');
let sections;
let loading = false;
function search() {
  if (!sections) return;
  const words = input.value.toLowerCase().trim().split(/\s+/);
  const hits = sections.filter(item => words.every(word => (item.title + item.text).toLowerCase().includes(word)));
  const rank = item => words.filter(word => item.title.toLowerCase().includes(word)).length;
  hits.sort((a, b) => rank(b) - rank(a));
  results.replaceChildren();
  results.scrollTop = 0;
  for (const hit of hits) {
    const result = document.createElement('a');
    result.href = hit.url;
    result.textContent = hit.title;
    const page = document.createElement('small');
    page.textContent = hit.page;
    result.append(page);
    result.onclick = () => dialog.close();
    results.append(result);
  }
  if (!hits.length) results.textContent = 'No matching sections.';
}
find.hidden = false;
find.onclick = async () => {
  dialog.showModal();
  input.select();
  if (sections) return search();
  if (loading) return;
  loading = true;
  results.textContent = 'Loading…';
  try {
    const response = await fetch('search.json');
    if (!response.ok) throw new Error(response.statusText);
    sections = await response.json();
    search();
  } catch {
    results.textContent = 'Could not load the search index. Check your connection and reopen search.';
  } finally {
    loading = false;
  }
};
input.oninput = search;
dialog.querySelector('button').onclick = () => dialog.close();
dialog.querySelector('form').onsubmit = event => {
  event.preventDefault();
  results.querySelector('a')?.click();
};
dialog.onkeydown = event => {
  if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
    event.preventDefault();
    const current = results.querySelector(':focus');
    if (event.key === 'ArrowDown') (current?.nextElementSibling || results.firstElementChild)?.focus();
    else (current?.previousElementSibling || input).focus();
  }
};
document.addEventListener('keydown', event => {
  if (!dialog.open && (event.key === '/' || ((event.ctrlKey || event.metaKey) && event.key === 'k'))) {
    event.preventDefault();
    find.click();
  }
});
