// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (C) 2026 LuxAlgo

import { Series } from '../Series';
import { PineTypeObject } from '../namespaces/PineTypeObject';
import { PineArrayObject } from '../namespaces/array/PineArrayObject';
import { arrayStore } from '../namespaces/array/capacity';
import { backingArray, isSliceView, restoreSliceLength } from '../namespaces/array/sliceView';
import { PineMapObject } from '../namespaces/map/PineMapObject';
import { PineMatrixObject } from '../namespaces/matrix/PineMatrixObject';
import { matrixRestructured, matrixStore } from '../namespaces/matrix/capacity';

type MutableEntry =
    | { kind: 'rawArray'; target: any[]; elements: any[] }
    | { kind: 'sliceView'; view: any[]; length: number }
    | { kind: 'map'; target: Map<any, any>; entries: [any, any][] }
    | { kind: 'matrix'; target: any[][]; rows: any[][] }
    | { kind: 'udt'; target: PineTypeObject; fields: [string, boolean, any][] };

export type MutableStateSnapshot = MutableEntry[];

const CONTEXT_VAR_NAMES = ['const', 'var', 'let', 'params'] as const;

function collectContainers(context: any): any[] {
    const containers: any[] = [context];
    if (context?.lctx) {
        context.lctx.forEach((lctx: any) => containers.push(lctx));
    }
    return containers;
}

function getUdtKeys(udt: PineTypeObject): Set<string> {
    return new Set<string>([...(udt._udt?._definitionKeys ?? []), ...Object.keys(udt.__def__ ?? {})]);
}

/**
 * Snapshot in-place mutable Pine reference objects (`array`, `map`, `matrix`, and UDT fields)
 * reachable from non-`varip` context variables before the forming bar executes.
 *
 * `Series` snapshots only store shallow slot references (`lastVal`), so in-place mutations
 * (`arr.push`, `map.put`, `mat.set`, `udt.field := ...`) on persistent objects would otherwise
 * survive bar rollback and accumulate across streaming ticks. Objects reachable from `varip`
 * slots are marked first and excluded so `varip` collections keep their intrabar mutations.
 */
export function snapshotMutableState(context: any): MutableStateSnapshot {
    const containers = collectContainers(context);
    const varipObjects = new Set<object>();

    const markVarip = (val: any): void => {
        if (!val || typeof val !== 'object' || varipObjects.has(val)) return;

        if (val instanceof PineArrayObject) {
            varipObjects.add(val);
            const store = arrayStore(val);
            if (store && !varipObjects.has(store)) {
                varipObjects.add(store);
                if (isSliceView(store)) {
                    const root = backingArray(store);
                    if (root && !varipObjects.has(root)) {
                        varipObjects.add(root);
                        for (const el of root) markVarip(el);
                    }
                }
                for (const el of store) markVarip(el);
            }
            return;
        }

        if (val instanceof PineMapObject) {
            varipObjects.add(val);
            if (val.map && !varipObjects.has(val.map)) {
                varipObjects.add(val.map);
                for (const [k, v] of val.map.entries()) {
                    markVarip(k);
                    markVarip(v);
                }
            }
            return;
        }

        if (val instanceof PineMatrixObject) {
            varipObjects.add(val);
            const store = matrixStore(val);
            if (store && !varipObjects.has(store)) {
                varipObjects.add(store);
                for (const row of store) {
                    for (const cell of row) markVarip(cell);
                }
            }
            return;
        }

        if (val instanceof PineTypeObject) {
            varipObjects.add(val);
            for (const key of getUdtKeys(val)) {
                if (Object.prototype.hasOwnProperty.call(val, key)) {
                    markVarip((val as any)[key]);
                }
            }
        }
    };

    // Pass 1: exclude all objects reachable from `varip` slots (even if aliased by `let`/`params`).
    for (const container of containers) {
        for (const ctxVarName of CONTEXT_VAR_NAMES) {
            const bag = container?.[ctxVarName];
            if (!bag) continue;
            for (const key in bag) {
                const item = bag[key];
                if (item instanceof Series && item.varip && item.data.length > 0) {
                    markVarip(item.data[item.data.length - 1]);
                }
            }
        }
    }

    const entries: MutableEntry[] = [];
    const seen = new Set<object>(varipObjects);

    const visitRawArray = (arr: any[]): void => {
        if (!arr || seen.has(arr)) return;
        seen.add(arr);
        const elements = arr.slice();
        entries.push({ kind: 'rawArray', target: arr, elements });
        for (const el of elements) visit(el);
    };

    const visit = (val: any): void => {
        if (!val || typeof val !== 'object' || seen.has(val)) return;

        if (val instanceof PineArrayObject) {
            seen.add(val);
            const store = arrayStore(val);
            if (!store) return;
            if (isSliceView(store)) {
                if (!seen.has(store)) {
                    seen.add(store);
                    entries.push({ kind: 'sliceView', view: store, length: store.length });
                }
                visitRawArray(backingArray(store));
            } else {
                visitRawArray(store);
            }
            return;
        }

        if (val instanceof PineMapObject) {
            seen.add(val);
            const target = val.map;
            if (target && !seen.has(target)) {
                seen.add(target);
                const mapEntries = Array.from(target.entries());
                entries.push({ kind: 'map', target, entries: mapEntries });
                for (const [k, v] of mapEntries) {
                    visit(k);
                    visit(v);
                }
            }
            return;
        }

        if (val instanceof PineMatrixObject) {
            seen.add(val);
            const store = matrixStore(val);
            if (store && !seen.has(store)) {
                seen.add(store);
                const rows = store.map((row) => row.slice());
                entries.push({ kind: 'matrix', target: store, rows });
                for (const row of rows) {
                    for (const cell of row) visit(cell);
                }
            }
            return;
        }

        if (val instanceof PineTypeObject) {
            seen.add(val);
            const fields: [string, boolean, any][] = [];
            for (const key of getUdtKeys(val)) {
                const hadOwn = Object.prototype.hasOwnProperty.call(val, key);
                const fieldVal = hadOwn ? (val as any)[key] : undefined;
                fields.push([key, hadOwn, fieldVal]);
                if (hadOwn) visit(fieldVal);
            }
            entries.push({ kind: 'udt', target: val, fields });
        }
    };

    // Pass 2: snapshot all mutable objects reachable from non-`varip` slots.
    for (const container of containers) {
        for (const ctxVarName of CONTEXT_VAR_NAMES) {
            const bag = container?.[ctxVarName];
            if (!bag) continue;
            for (const key in bag) {
                const item = bag[key];
                if (item instanceof Series && !item.varip && item.data.length > 0) {
                    visit(item.data[item.data.length - 1]);
                }
            }
        }
    }

    return entries;
}

/**
 * Restore all snapshotted mutable Pine objects in-place without mutating the snapshot itself,
 * so the same snapshot remains reusable across multiple ticks of the forming bar.
 */
export function restoreMutableState(snapshot: MutableStateSnapshot | undefined): void {
    if (!snapshot) return;

    for (const entry of snapshot) {
        switch (entry.kind) {
            case 'rawArray': {
                entry.target.length = entry.elements.length;
                for (let i = 0; i < entry.elements.length; i++) {
                    entry.target[i] = entry.elements[i];
                }
                break;
            }
            case 'sliceView': {
                restoreSliceLength(entry.view, entry.length);
                break;
            }
            case 'map': {
                // Bypass BoundedPineMap.prototype.set so rollback never charges executionBudget.
                Map.prototype.clear.call(entry.target);
                for (const [k, v] of entry.entries) {
                    Map.prototype.set.call(entry.target, k, v);
                }
                break;
            }
            case 'matrix': {
                entry.target.length = entry.rows.length;
                for (let i = 0; i < entry.rows.length; i++) {
                    entry.target[i] = entry.rows[i].slice();
                }
                matrixRestructured(entry.target);
                break;
            }
            case 'udt': {
                for (const [key, hadOwn, val] of entry.fields) {
                    if (hadOwn) (entry.target as any)[key] = val;
                    else delete (entry.target as any)[key];
                }
                break;
            }
        }
    }
}
