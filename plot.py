# Charts for fork issue #1278 / PR #1279 from the JMH results in ../bench2/run-*/result.json.
import json, os, sys
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D

B = '/experiments/scratch/trie-stage3-proposal/bench2'
OUT = os.path.dirname(os.path.abspath(__file__)) + '/out'
os.makedirs(OUT, exist_ok=True)

THEMES = {
    'light': dict(surface='#ffffff', text='#191919', text2='#666666', grid='#e6e6e6', axis='#bdbdbd',
                  base='#8c8c8c', commits=['#84b9f3', '#257de0', '#0f4a96'],
                  rounds=['#257de0', '#f47230', '#00b894']),
    'dark': dict(surface='#191919', text='#efefef', text2='#9c9c9c', grid='#2e2e2e', axis='#555555',
                 base='#8c8c8c', commits=['#1b64be', '#338ced', '#9dc8f7'],
                 rounds=['#338ced', '#e76624', '#00a888']),
}
VARIANT_LABEL = {'base': 'base', 'f1': 'commit 1', 'f2': 'commits 1–2', 'f3': 'commits 1–3'}
VARIANT_MARK = {'base': 'o', 'f1': 's', 'f2': '^', 'f3': 'D'}
ROUND_MARK = ['o', 's', '^']


def load(tag, variant):
    out = {}
    f = f'{B}/run-{tag}-{variant}/result.json'
    for r in json.load(open(f)):
        p = r.get('params', {})
        key = (r['benchmark'].split('.')[-1],) + tuple(sorted(p.items()))
        m = r['primaryMetric']
        g = r['secondaryMetrics']['gc.alloc.rate.norm']
        out[key] = dict(score=m['score'], err=m['scoreError'], raw=m['rawData'],
                        alloc=g['score'], aerr=g['scoreError'])
    return out


def k(bench, **params):
    return (bench,) + tuple(sorted(params.items()))


# operation: (label, group, tags, variants, key)
CONV = [(f'convert, {l}', 'Convert one update (commit 1)', ['fu1', 'fu2'], ['base', 'f1'],
         k('convertToTrie', factory='STAGE2', shape=s))
        for l, s in [('key-value', 'kv'), ('one map element', 'put_attr'), ('12-element map', 'replace_attrs')]]
WRITE = [(f'write, {l}', 'Write (all three commits)', ['fw1', 'fw2'], ['base', 'f1', 'f3'], k('write', workload=w))
         for l, w in [('key-value', 'kv'), ('profiles mix', 'profiles')]]
READ = [(f'read, {l}', 'Read (all three commits)', ['fr1', 'fr2', 'fr3'], ['base', 'f1', 'f2', 'f3'], k('read', workload=w))
        for l, w in [('key-value', 'kv'), ('profiles row', 'profiles')]]
CLUSTERED = [(f'clustered, {l}{d}', 'Read (all three commits)', ['fn1', 'fn2', 'fn3'], ['base', 'f1', 'f2', 'f3'],
              k('read', rangeDeletion=rd, shape=s))
             for rd, d in [('false', ''), ('true', ',\nwith a deletion branch')]
             for l, s in [('one row', 'one'), ('four rows', 'four'), ('missing row', 'miss')]]
OPS = CONV + WRITE + READ + CLUSTERED

DATA = {}
for _, _, tags, variants, _ in OPS:
    for t in tags:
        for v in variants:
            if (t, v) not in DATA:
                DATA[(t, v)] = load(t, v)


def style(ax, th):
    ax.set_facecolor(th['surface'])
    for s in ('top', 'right'):
        ax.spines[s].set_visible(False)
    for s in ('left', 'bottom'):
        ax.spines[s].set_color(th['axis'])
    ax.tick_params(colors=th['text2'], labelsize=8)
    ax.grid(True, color=th['grid'], linewidth=0.8)
    ax.set_axisbelow(True)


def fig(th, w, h):
    f = plt.figure(figsize=(w, h), dpi=150)
    f.patch.set_facecolor(th['surface'])
    return f


def save(f, name, theme):
    f.savefig(f'{OUT}/{name}-{theme}.png', facecolor=f.get_facecolor())
    plt.close(f)


def last(variants):
    return variants[-1]


def summary(theme):
    """Change of the last variant against base, per operation and round: time and allocation."""
    th = THEMES[theme]
    ops = OPS
    f = fig(th, 10, 7.4)
    axes = f.subplots(1, 2, sharey=True)
    ys, labels, y = [], [], 0
    groups = []
    for label, group, tags, variants, key in ops:
        if not groups or groups[-1][0] != group:
            groups.append([group, y])
            y += 0.7
        ys.append(y)
        labels.append(label.replace(',\n', ', '))
        y += 1
    for ax, metric, title in ((axes[0], ('score', 'err'), 'Time per operation'),
                              (axes[1], ('alloc', 'aerr'), 'Bytes allocated per operation')):
        style(ax, th)
        ax.axvline(0, color=th['text2'], linewidth=1)
        for i, (label, group, tags, variants, key) in enumerate(ops):
            for ri, t in enumerate(tags):
                b = DATA[(t, 'base')][key]
                c = DATA[(t, last(variants))][key]
                pct = (c[metric[0]] - b[metric[0]]) / b[metric[0]] * 100
                e = (b[metric[1]] + c[metric[1]]) / b[metric[0]] * 100
                yy = ys[i] + (ri - (len(tags) - 1) / 2) * 0.22
                ax.errorbar(pct, yy, xerr=e, fmt=ROUND_MARK[ri], color=th['rounds'][ri], markersize=5,
                            elinewidth=1.4, capsize=0, markeredgecolor=th['surface'], markeredgewidth=0.8)
        ax.set_title(title, color=th['text'], fontsize=10, loc='left')
        ax.set_xlabel('change against base, %', color=th['text2'], fontsize=8)
        ax.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f'{v:+.0f}'))
    axes[0].set_yticks(ys, labels)
    axes[0].invert_yaxis()
    for g, gy in groups:
        axes[0].text(-0.02, gy - 0.05, g, transform=axes[0].get_yaxis_transform(), ha='right', va='center',
                     color=th['text'], fontsize=8.5, fontweight='bold')
    for lab in axes[0].get_yticklabels():
        lab.set_color(th['text'])
    handles = [Line2D([], [], linestyle='none', marker=ROUND_MARK[i], color=th['rounds'][i], markersize=6,
                      label=f'round {i + 1}') for i in range(3)]
    leg = f.legend(handles=handles, loc='upper right', ncol=3, frameon=False, fontsize=8, bbox_to_anchor=(0.99, 0.995))
    for t in leg.get_texts():
        t.set_color(th['text'])
    f.suptitle('Change against base, per round', x=0.01, ha='left', color=th['text'], fontsize=11, fontweight='bold')
    f.text(0.01, 0.005, 'Each bar is the base error plus the change\'s error (99.9 %, 2 forks), as a share of base. '
                        'Conversion: commit 1 alone; writes and reads: all three commits.',
           color=th['text2'], fontsize=7.5)
    f.subplots_adjust(left=0.36, right=0.99, top=0.92, bottom=0.08, wspace=0.08)
    save(f, 'summary', theme)


def over_time(theme, name, ops, title):
    """Each measurement iteration of each fork, per round, one line per variant."""
    th = THEMES[theme]
    nrounds = max(len(o[2]) for o in ops)
    f = fig(th, 10, 1.0 + 1.55 * len(ops))
    axes = f.subplots(len(ops), nrounds, sharey='row', squeeze=False)
    for r, (label, group, tags, variants, key) in enumerate(ops):
        for c in range(nrounds):
            ax = axes[r][c]
            style(ax, th)
            if c >= len(tags):
                ax.set_visible(False)
                continue
            t = tags[c]
            for v in variants:
                raw = DATA[(t, v)][key]['raw']
                n = len(raw[0])
                col = th['base'] if v == 'base' else th['commits'][['f1', 'f2', 'f3'].index(v)]
                for fi, fork in enumerate(raw):
                    xs = [fi * (n + 1) + i + 1 for i in range(len(fork))]
                    ax.plot(xs, [x / 1000 for x in fork], color=col, linewidth=1.6, marker=VARIANT_MARK[v],
                            markersize=3.5, markeredgecolor=th['surface'], markeredgewidth=0.5)
            n = len(DATA[(t, 'base')][key]['raw'][0])
            ax.set_xticks([1, n, n + 2, 2 * n + 1], ['1', str(n), '1', str(n)])
            ax.axvline(n + 1, color=th['axis'], linewidth=0.8, linestyle=':')
            if r == 0:
                ax.set_title(f'round {c + 1}', color=th['text'], fontsize=9)
            if r == len(ops) - 1:
                ax.set_xlabel('iteration, fork 1 | fork 2', color=th['text2'], fontsize=7.5)
            if c == 0:
                ax.set_ylabel(label + '\nµs', color=th['text'], fontsize=8)
    variants = max((o[3] for o in ops), key=len)
    handles = [Line2D([], [], color=th['base'] if v == 'base' else th['commits'][['f1', 'f2', 'f3'].index(v)],
                      marker=VARIANT_MARK[v], markersize=5, linewidth=1.6, label=VARIANT_LABEL[v]) for v in variants]
    H = 1.0 + 1.55 * len(ops)
    leg = f.legend(handles=handles, loc='upper left', ncol=len(handles), frameon=False, fontsize=8,
                   bbox_to_anchor=(0.005, 1 - 0.38 / H))
    for tx in leg.get_texts():
        tx.set_color(th['text'])
    f.suptitle(title, x=0.01, y=1 - 0.12 / H, ha='left', va='top', color=th['text'], fontsize=11, fontweight='bold')
    f.subplots_adjust(left=0.17, right=0.99, top=1 - 0.95 / H, bottom=0.55 / H,
                      hspace=0.35, wspace=0.08)
    save(f, name, theme)


def per_commit(theme):
    """Reads: time and allocation at each cumulative commit, one line per round."""
    th = THEMES[theme]
    ops = READ + CLUSTERED
    f = fig(th, 10, 1.1 + 1.45 * len(ops))
    axes = f.subplots(len(ops), 2, squeeze=False)
    xs = [0, 1, 2, 3]
    for r, (label, group, tags, variants, key) in enumerate(ops):
        for c, (m, e, unit, scale) in enumerate((('score', 'err', 'µs', 1000), ('alloc', 'aerr', 'KB', 1000))):
            ax = axes[r][c]
            style(ax, th)
            for ri, t in enumerate(tags):
                vals = [DATA[(t, v)][key][m] / scale for v in variants]
                errs = [DATA[(t, v)][key][e] / scale for v in variants]
                off = (ri - 1) * 0.08
                ax.errorbar([x + off for x in xs], vals, yerr=errs if c == 0 else None, color=th['rounds'][ri],
                            marker=ROUND_MARK[ri], markersize=4.5, linewidth=1.4, elinewidth=1, capsize=0,
                            markeredgecolor=th['surface'], markeredgewidth=0.6)
            if c == 1:
                lo, hi = ax.get_ylim()
                if hi - lo < 1.2:
                    mid = (lo + hi) / 2
                    ax.set_ylim(mid - 0.6, mid + 0.6)
            ax.set_xticks(xs, ['base', 'commit 1', 'commit 2', 'commit 3'] if r == len(ops) - 1 else [''] * 4)
            ax.set_xlim(-0.3, 3.3)
            if r == 0:
                ax.set_title('Time per read (± 99.9 % error)' if c == 0 else 'Bytes allocated per read',
                             color=th['text'], fontsize=9.5, loc='left')
            ax.set_ylabel((label + '\n' if c == 0 else '') + unit, color=th['text'], fontsize=8)
    handles = [Line2D([], [], color=th['rounds'][i], marker=ROUND_MARK[i], markersize=5, linewidth=1.4,
                      label=f'round {i + 1}') for i in range(3)]
    h = 1.1 + 1.45 * len(ops)
    leg = f.legend(handles=handles, loc='upper left', ncol=3, frameon=False, fontsize=8,
                   bbox_to_anchor=(0.005, 1 - 0.38 / h))
    for tx in leg.get_texts():
        tx.set_color(th['text'])
    f.suptitle('Reads at each commit (cumulative)', x=0.01, y=1 - 0.12 / h, ha='left', va='top', color=th['text'],
               fontsize=11, fontweight='bold')
    f.subplots_adjust(left=0.19, right=0.99, top=1 - 1.0 / h, bottom=0.45 / h, hspace=0.3, wspace=0.22)
    save(f, 'per-commit', theme)


for theme in THEMES:
    summary(theme)
    per_commit(theme)
    over_time(theme, 'iterations-writes', CONV + WRITE, 'Conversion and writes: every measurement iteration')
    over_time(theme, 'iterations-reads', READ, 'Reads: every measurement iteration')
    over_time(theme, 'iterations-clustered', CLUSTERED, 'Clustered reads: every measurement iteration')
print('ok')
