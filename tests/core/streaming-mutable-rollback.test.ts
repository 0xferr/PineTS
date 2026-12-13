// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (C) 2026 LuxAlgo

import { describe, it, expect } from 'vitest';
import PineTS from 'PineTS.class';
import type { IProvider, ISymbolInfo } from '@pinets/marketData/IProvider';
import type { Kline } from '@pinets/marketData/types';

type Step = { kind: 'tick'; close: number } | { kind: 'newbar'; close: number };

class ScriptedProvider implements IProvider {
    public bars: Kline[];
    public pollCount = 0;
    private steps: Step[];

    constructor(historyCloses: number[], steps: Step[]) {
        const baseTime = 1700000000000;
        this.bars = historyCloses.map((c, i) => ({
            openTime: baseTime + i * 60_000,
            open: 100,
            high: Math.max(100, c) + 1,
            low: Math.min(100, c) - 1,
            close: c,
            volume: 10,
            closeTime: baseTime + (i + 1) * 60_000 - 1,
            quoteAssetVolume: 0,
            numberOfTrades: 0,
            takerBuyBaseAssetVolume: 0,
            takerBuyQuoteAssetVolume: 0,
            ignore: 0,
        }));
        this.steps = steps;
    }

    async getMarketData(_tickerId: string, _tf: string, _limit?: number, sDate?: number): Promise<Kline[]> {
        if (sDate === undefined) return this.bars.map((b) => ({ ...b }));

        const step = this.steps[this.pollCount];
        this.pollCount++;

        if (step) {
            if (step.kind === 'tick') {
                const last = this.bars[this.bars.length - 1];
                this.bars[this.bars.length - 1] = { ...last, close: step.close, high: Math.max(last.high, step.close) };
            } else {
                const i = this.bars.length;
                const baseTime = 1700000000000;
                this.bars.push({
                    openTime: baseTime + i * 60_000,
                    open: 100,
                    high: Math.max(100, step.close) + 1,
                    low: Math.min(100, step.close) - 1,
                    close: step.close,
                    volume: 10,
                    closeTime: baseTime + (i + 1) * 60_000 - 1,
                    quoteAssetVolume: 0,
                    numberOfTrades: 0,
                    takerBuyBaseAssetVolume: 0,
                    takerBuyQuoteAssetVolume: 0,
                    ignore: 0,
                });
            }
        }

        return this.bars.filter((b) => b.openTime >= sDate).map((b) => ({ ...b }));
    }

    async getSymbolInfo(): Promise<ISymbolInfo> {
        return { mintick: 0.01, pointvalue: 1, currency: 'USD', timezone: 'UTC' } as unknown as ISymbolInfo;
    }

    configure(): void {}
}

async function runStream(history: number[], steps: Step[], code: string) {
    const provider = new ScriptedProvider(history, steps);
    const pine = new PineTS(provider as any, 'FAKE', '1');
    await pine.ready();

    let full: any = null;
    await new Promise<void>((resolve, reject) => {
        const s = pine.stream(code, { interval: 1, pageSize: history.length });
        s.on('error', (e: any) => reject(e));
        s.on('data', (ctx: any) => {
            full = ctx.fullContext ?? ctx;
            if (provider.pollCount >= steps.length) {
                s.stop();
                resolve();
            }
        });
        setTimeout(() => {
            s.stop();
            resolve();
        }, 60_000);
    });

    return full;
}

describe('Streaming mutable state rollback', () => {
    it('rolls back nested UDT/map/array mutations across ticks on an unclosed bar (08_eager_var_init)', async () => {
        const code = `
//@version=6
indicator("Issue 08 mutable rollback", overlay = true)

type Bucket
    array<float> items

type Store
    map<string, Bucket> data

makeStore() =>
    var m = map.new<string, Bucket>()
    m.put("main", Bucket.new(array.new<float>()))
    Store.new(m)

var store = makeStore()

bucket = store.data.get("main")
if not na(bucket)
    bucket.items.push(close)

cnt = not na(bucket) ? bucket.items.size() : -1
expected = bar_index + 1
plotchar(cnt, "cnt")
plotchar(expected, "expected")
`;
        const history = [100, 101, 102, 103];
        const steps: Step[] = [
            { kind: 'tick', close: 103.1 },
            { kind: 'tick', close: 103.2 },
            { kind: 'tick', close: 103.3 },
            { kind: 'newbar', close: 104 },
            { kind: 'tick', close: 104.1 },
            { kind: 'tick', close: 104.2 },
        ];

        const full = await runStream(history, steps, code);
        const cnts = full.plots.cnt.data.map((d: any) => d.value);
        const expecteds = full.plots.expected.data.map((d: any) => d.value);

        // History: bars 0..3 -> 1, 2, 3, 4
        // 3 ticks on bar 3 -> 4, 4, 4
        // newbar 4 (re-runs bar 3 final + runs bar 4) -> 4, 5
        // 2 ticks on bar 4 -> 5, 5
        expect(cnts).toEqual(expecteds);
        expect(cnts).toEqual([1, 2, 3, 4, 4, 4, 4, 4, 5, 5, 5]);
    }, 90_000);

    it('rolls back direct var array, map, matrix, and UDT field mutations across ticks', async () => {
        const code = `
//@version=6
indicator("direct mutable var rollback")

type Counter
    int count
    float lastClose

var arr = array.new<float>()
var mp = map.new<string, int>()
var mat = matrix.new<float>(1, 1, 0.0)
var ctr = Counter.new(0, 0.0)

arr.push(close)
prev = nz(mp.get("hits"), 0)
mp.put("hits", prev + 1)
mat.set(0, 0, mat.get(0, 0) + 1)
ctr.count += 1
ctr.lastClose := close

plotchar(arr.size(), "arrSize")
plotchar(mp.get("hits"), "mapHits")
plotchar(mat.get(0, 0), "matVal")
plotchar(ctr.count, "udtCount")
plotchar(ctr.lastClose, "udtLastClose")
`;
        const history = [100, 101, 102, 103];
        const steps: Step[] = [
            { kind: 'tick', close: 103.5 },
            { kind: 'tick', close: 103.8 },
            { kind: 'newbar', close: 105 },
        ];

        const full = await runStream(history, steps, code);
        const expectedCounts = [1, 2, 3, 4, 4, 4, 4, 5];

        expect(full.plots.arrSize.data.map((d: any) => d.value)).toEqual(expectedCounts);
        expect(full.plots.mapHits.data.map((d: any) => d.value)).toEqual(expectedCounts);
        expect(full.plots.matVal.data.map((d: any) => d.value)).toEqual(expectedCounts);
        expect(full.plots.udtCount.data.map((d: any) => d.value)).toEqual(expectedCounts);
        expect(full.plots.udtLastClose.data.map((d: any) => d.value)).toEqual([100, 101, 102, 103, 103.5, 103.8, 103.8, 105]);
    }, 90_000);

    it('rolls back array.slice view length and backing array mutations across ticks', async () => {
        const code = `
//@version=6
indicator("slice view rollback")

var base = array.from(1.0, 2.0, 3.0)
var view = base.slice(1, 3)

view.push(close)

plotchar(base.size(), "baseSize")
plotchar(view.size(), "viewSize")
`;
        const history = [100, 101, 102];
        const steps: Step[] = [
            { kind: 'tick', close: 102.5 },
            { kind: 'tick', close: 102.9 },
            { kind: 'newbar', close: 104 },
        ];

        const full = await runStream(history, steps, code);
        // Initial base size = 3, view size = 2. Each committed bar pushes 1.
        expect(full.plots.baseSize.data.map((d: any) => d.value)).toEqual([4, 5, 6, 6, 6, 6, 7]);
        expect(full.plots.viewSize.data.map((d: any) => d.value)).toEqual([3, 4, 5, 5, 5, 5, 6]);
    }, 90_000);

    it('does not roll back varip collection even when aliased by a let variable', async () => {
        const code = `
//@version=6
indicator("varip collection alias")

varip a = array.new<float>()
b = a
b.push(close)

plotchar(a.size(), "varipSize")
`;
        const history = [100, 101, 102];
        const steps: Step[] = [
            { kind: 'tick', close: 102.1 },
            { kind: 'tick', close: 102.2 },
            { kind: 'newbar', close: 103 },
        ];

        const full = await runStream(history, steps, code);
        // History: bars 0..2 -> 1, 2, 3
        // 2 ticks on bar 2 -> 4, 5
        // newbar 3 (re-runs bar 2 final + runs bar 3) -> 6, 7
        expect(full.plots.varipSize.data.map((d: any) => d.value)).toEqual([1, 2, 3, 4, 5, 6, 7]);
    }, 90_000);

    it('handles cyclic UDT references without infinite recursion during snapshot/restore', async () => {
        const code = `
//@version=6
indicator("cyclic UDT rollback")

type Node
    int hits
    Node next

makeCycle() =>
    n = Node.new(0, na)
    n.next := n
    n

var root = makeCycle()
root.hits += 1

plotchar(root.next.hits, "hits")
`;
        const history = [100, 101, 102];
        const steps: Step[] = [
            { kind: 'tick', close: 102.5 },
            { kind: 'newbar', close: 103 },
        ];

        const full = await runStream(history, steps, code);
        expect(full.plots.hits.data.map((d: any) => d.value)).toEqual([1, 2, 3, 3, 3, 4]);
    }, 90_000);
});
