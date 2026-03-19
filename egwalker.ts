import PriorityQueue from "priorityqueuejs"

type agentId = string
type LocalVersion = number

export type Id = [agent: agentId, id: number] 

// Last known seq number for every agent 
type RemoteVersion = Record<agentId, number> 

const idEq = (a: Id, b: Id) => 
    a === b || a[0] === b[0] && a[1] === b[1]

const sortLocalVersions = (versions: LocalVersion[]) => {
    return versions.sort((a, b) => a - b)
}

function idToLocalVersion<T>(oplog: OpLog<T>, id: Id) : LocalVersion{
    const idx = oplog.log.findIndex(op => idEq(op.id, id))
    if (idx == -1) throw Error("Missing id in oplog: " + id)
    return idx
}

/* 
Part I: Operation Log 
-----------------------
In this part we build up the mechanisms for maintaining an operation log per replica 
This operation log corresponds to the "event graph" in the eg-walker paper
Using this operation log we know how to maintain a distributed, consistent version of operations performed by 
different agents on a shared document.
*/

type OpExt<T> = {
    type: 'insert' | 'delete',
    content: T, 
    pos: number,
}

type Op<T> = {
    type: 'insert' | 'delete',
    content: T,
    pos: number,
    id: Id, 
    parents: LocalVersion[]
}

type OpLog<T> = {
    log: Op<T>[],
    frontier: LocalVersion[], 
    version: RemoteVersion,
}

function createOpLog<T>() : OpLog<T> {
    return {
        log: [],
        frontier: [],
        version: {},
    }
}

function pushLocalOp<T>(oplog: OpLog<T>, agent: agentId, op: OpExt<T>) {
    const seqNumber = (oplog.version[agent] ?? -1) + 1
    const lversion = oplog.log.length
    
    oplog.log.push({
        ... op, 
        id: [agent, seqNumber],
        parents: oplog.frontier,
    })

    oplog.frontier = [lversion]
    oplog.version[agent] = seqNumber
}

function advanceFrontier(frontier: LocalVersion[], lv: LocalVersion, parents: LocalVersion[]) : LocalVersion[] {
    // Remove the parents of the new operation from the log 
    const newFrontier = frontier.filter(v => !parents.includes(v))
    newFrontier.push(lv)
    return sortLocalVersions(newFrontier)
}

function pushRemoteOp<T>(oplog: OpLog<T>, op: Op<T>, parentIds: Id[]) {
    const [agent, seq] = op.id
    const lastSeq = oplog.version[agent] ?? -1 
    if (seq <= lastSeq) {
        console.log("Received duplicate operation from agent " + agent + " with seq " + seq)
        return
    } else if (seq > lastSeq + 1) {
        throw Error(`Missing operation from agent ${agent}. Expected seq ${lastSeq + 1}, got ${seq}`)
    }
        
    const lv = oplog.log.length

    // We need to do this because local version is different for all replicas
    // Therefore, the replica sending the op cant directly send its local version
    // They therefore send the ids of their parent operations
    // We find those operations in our oplog and convert them to our own local versions
    const newParents = sortLocalVersions(parentIds.map(id => idToLocalVersion(oplog, id)))

    oplog.log.push({
        ...op,
        parents : newParents,
    }) 

    oplog.frontier = advanceFrontier(oplog.frontier, lv, newParents)
    oplog.version[agent] = seq
}

function localInsert<T>(oplog: OpLog<T>, agent: agentId, content: T[], pos: number) {
    for (const c of content) {
        pushLocalOp(oplog, agent, {
            type: 'insert',
            content: c,
            pos,
        })
        pos++
    }
    
}

function localDelete<T>(oplog: OpLog<T>, agent: agentId, pos: number, nDel : number) {
    for (let i = 0; i < nDel; i++) {
        pushLocalOp(oplog, agent, {
            type: 'delete',
            content: null,
            pos,
        })
    }
}

function mergeInto<T>(src: OpLog<T>, dest: OpLog<T>) {
    for (const op of src.log) {
        const parentIds = op.parents.map(lv => src.log[lv]!.id)
        pushRemoteOp(dest, op, parentIds)
    } 
}


/* 
Part II: Replaying the log  
---------------------------------
In this part we build up the mechanisms for obtaining a document from the 
operation log. This means essentially replaying the operations in a deterministic, 
consistent way across replicas
*/

function expandVersionToSet<T>(oplog: OpLog<T>, frontier: LocalVersion[]) : Set<LocalVersion> {
    let set = new Set<LocalVersion>()
    let toExpand = frontier.slice()
    while (toExpand.length > 0) {
        const lv = toExpand.pop()!
        if (set.has(lv)) continue
        set.add(lv)
        const op = oplog.log[lv]!
        toExpand.push(... op.parents)
    }
    return set
}

type DiffResult = {
    aOnly: LocalVersion[],
    bOnly: LocalVersion[],
}

// function versionDiff<T>(oplog: OpLog<T>, a: LocalVersion[], b: LocalVersion[]) : DiffResult {
//     // naive implementation 
//     const aExpand = expandVersionToSet(oplog, a)
//     const bExpand = expandVersionToSet(oplog, b)

//     return {
//         aOnly: [... aExpand.difference(bExpand)], 
//         bOnly: [... bExpand.difference(aExpand)],
//     }
// }

// We can create a faster version of diff by using the concept of "critical versions"
// Critical versions basically partition the graph into stuff which is shared, and stuff which is unique to branches 
function versionDiff<T>(oplog: OpLog<T>, a: LocalVersion[], b: LocalVersion[]) : DiffResult {
    const enum DiffFlag { A, B, Shared }
    const flags = new Map<LocalVersion, DiffFlag>()

    let numShared = 0 
    const queue = new PriorityQueue<LocalVersion>()

    function enq(v: LocalVersion, flag: DiffFlag) {
        // Queue v with the specified flag 
        const oFlag = flags.get(v)
        if (oFlag == null) {
            queue.enq(v)
            flags.set(v,flag)
            if (flag === DiffFlag.Shared) numShared++
        } else if (flag !== oFlag && oFlag !== DiffFlag.Shared) {
            flags.set(v, DiffFlag.Shared)
            numShared++
        }
    }

    for (const v of a) enq(v, DiffFlag.A)
    for (const v of b) enq(v, DiffFlag.B)

    const aOnly: LocalVersion[] = []
    const bOnly: LocalVersion[] = []    

    // If queue.size == numShared
    // All remaining versions in the queue are shared, so we can stop here
    while (queue.size() > numShared) {
        const lv = queue.deq()!
        const flag = flags.get(lv)!
        if (flag == DiffFlag.A) {
            aOnly.push(lv)
        } else if (flag == DiffFlag.B) {
            bOnly.push(lv)
        } else {
            numShared--
        }

        const op = oplog.log[lv]!
        for (const p of op.parents) enq(p, flag)
    } 

    return { aOnly, bOnly }
}


const NOT_YET_INSERTED = -1
const INSERTED = 0

const DELETED = true

type DocItem = {
    lv: LocalVersion, 
    originLeft: LocalVersion | -1, 
    originRight: LocalVersion | -1,
    prepareState: number, // current state
    effectState: boolean
}

export type Doc = {
    items: DocItem[],
    currentVersion: LocalVersion[], // prepareState (current) corresponds to this version
    delTargets: LocalVersion[], // local versions of delete operations 
    itemsByLV: DocItem[] // Map of LV -> DocItem 
}

function findByCurrentPos(items: DocItem[], targetPos: number) : {idx: number, endPos: number} {
    let curPos = 0 
    let endPos = 0 
    let idx = 0 
    
    while (curPos < targetPos) {
        if (idx >= items.length) {
            throw Error("Position out of bounds")
        }
 
        const item = items[idx]!

        // we only advance the position for items which are currently inserted in the document
        // otherwise they might not be visible to the user who made the changes (Not inserted yet)
        // or they may already be deleted
        if (item.prepareState == INSERTED) {
            curPos++
        } 

        // this is like the position in "everything visited so far"
        if (item.effectState != DELETED) {
            endPos++
        }
        idx++
    }  

    return {idx, endPos}
}

function findItemIdxAtId<T>(items: DocItem[], id: LocalVersion) : number {
    const idx = items.findIndex(item => item.lv === id)
    if (idx === -1) throw Error("Item not found")
    return idx
}

function findTarget<T>(doc: Doc, oplog: OpLog<T>, opLv: LocalVersion) : DocItem {
    const op = oplog.log[opLv]!

    // Why do we need to do this?
    // When we are retreating an insert, the local version of the op to be retreated is just the lv of the insert op 
    // When deleting, the version which we want to undo is whatever was deleted by operation with lv opLv, stored in delTargets
    const targetLV = op.type === 'insert'
    ? opLv : doc.delTargets[opLv]!

    // this is the actual item which we are operating on
    return doc.itemsByLV[targetLV]!
}


function retreat<T>(doc: Doc, oplog: OpLog<T>, opLv: LocalVersion) {
    const item = findTarget(doc, oplog, opLv)
    item.prepareState--;
}

function advance<T>(doc: Doc, oplog: OpLog<T>, opLv: LocalVersion) {
    const item = findTarget(doc, oplog, opLv)
    item.prepareState++;
}

function integrate<T>(doc: Doc, oplog: OpLog<T>, item: DocItem, snapshot: T[], idx: number, endPos: number, rightIdx: number) {
    /* 
        This function is to figure out where to insert the new item in the document snapshot 
    */
    let scanIdx = idx
    let scanEndPos = endPos 

    // If originLeft is -1 => we inserted at the start of the doc 
    let left = scanIdx - 1
    let right = item.originRight == -1 ? doc.items.length : rightIdx

    let scanning = false

    while (scanIdx < right) {
        let other = doc.items[scanIdx]!
        
        // Only stuff which is NYI is concurrent with this insert 
        if (other.prepareState != NOT_YET_INSERTED) break
        
        // originLeft and originRight for the object at scanIdx
        let oleft = other.originLeft == -1 ? -1 : findItemIdxAtId(doc.items, other.originLeft)
        let oright = other.originRight == -1 ? doc.items.length : findItemIdxAtId(doc.items, other.originRight)

        // The agents for new and existing item, for tie-breaking
        const itemAgent = oplog.log[item.lv]?.id[0]!
        const otherAgent = oplog.log[other.lv]?.id[0]!

        if (oleft < left || (oleft === left && oright === right && itemAgent < otherAgent)) {
            break
        }
        
        if (oleft === left) {
            // if oleft === left keep scanning if oright < right - looking for a case where we fall into some other bucket 
            scanning = oright < right
        }

        if (other.effectState != DELETED) scanEndPos++
        scanIdx++
        
        if (!scanning) {
            // if we are in the case right < oright: we resume our search for insertion from this new scanIdx 
            idx = scanIdx
            endPos = scanEndPos
        }
    } 

    doc.items.splice(idx, 0, item)
    const op = oplog.log[item.lv]!
    if (op.type != 'insert') throw Error("Trying to integrate a non-insert op")
    snapshot.splice(endPos, 0, op.content)
}

function apply<T>(doc: Doc, oplog: OpLog<T>, opLv: LocalVersion, snapshot: T[]) {
    const op = oplog.log[opLv]!

    if (op.type === 'delete') {
        // delete
        let {idx, endPos} = findByCurrentPos(doc.items, op.pos)
        
        // idx gives us basically the first index before which op.pos number of currently inserted items are located
        // there is no guarantee that the current item at index idx itself is currently inserted, so we need to move forward
        // similarly, we need to increment endPos as well 
        // intuition: Consider the case of [a,b,c,d,e] with [I,D,NYI,D,I]
        // findbyCurrentPos(items, 1) will give us idx = 1, endPos = 1. the item at index b though is not in inserted state. We increment and get 
        // idx = 5, endPos = 2. Which is correct. In the context of the user who made the delete, they didn't see the insert of c, so they delete e
        while (doc.items[idx]?.prepareState != INSERTED) {
            if (doc.items[idx]?.effectState != DELETED) endPos++
            idx++ 
        }
        if (idx >= doc.items.length) throw Error("Index out of bounds")
        
        const item = doc.items[idx]!
        
        if (item.effectState != DELETED) {
            item.effectState = DELETED
            snapshot.splice(endPos, 1)
        }

        item.prepareState = 1
        doc.delTargets[opLv] = item.lv
    } else {
        let {idx, endPos} = findByCurrentPos(doc.items, op.pos)

        // Do we know if we knew about the element at idx-1 ? YES! In findByCurrentPos
        // the item to the left will always be inserted because we only increment curPos if the item at idx is INSERTED
        // so the last time the loop is run the item at index idx is inserted and we essentially return idx+ 1
        const originLeft = idx == 0 ? -1 : doc.items[idx - 1]!.lv 

        // For the right, we should skip over elements till we find the first one which is not in "NYI" state
        // That means that the local replica has seen the operation corresponding to that item, so it can be used as a reference point for the new insert
        let originRight = -1
        let rightIdx = -1
        for (let i = idx; i < doc.items.length; i++) {
            const itemRight = doc.items[i]!
            if (itemRight.prepareState != NOT_YET_INSERTED) {
                originRight = itemRight.lv
                rightIdx = i
                break
            }
        }
        
        const newItem : DocItem = {
            lv: opLv,
            prepareState: INSERTED, 
            effectState: false, 
            originLeft,
            originRight,
        }

        doc.itemsByLV[opLv] = newItem

        // CRDT question: where do we insert the new item in the CRDT to be CONSISTENT?
        // We could just insert it at idx but this means that order is determined by order of traversal of log 
        // This is not consistent because operations may be different due to local versions 
        // Need to find a consistent, determinstic way of inserting items in the CRDT 
        // We will use se originleft, originright and some tie breaker 
        integrate(doc, oplog, newItem, snapshot, idx, endPos, rightIdx)
    } 
}

function replay<T>(oplog: OpLog<T>) : T[] {
    const doc: Doc = {
        items: [],
        currentVersion: [],
        delTargets: [],
        itemsByLV: [],
    }

    const snapshot: T[] = []

    for (let lv = 0; lv < oplog.log.length; lv++) {
        const op = oplog.log[lv]!

        const { aOnly, bOnly } = versionDiff(oplog, doc.currentVersion, op.parents)

        /* Why do we need CRDTs? */
        // Even after merging, even though the event graph is structurally the same
        // The order of operations may be different depending on local versions 
        // So we need some way of applying the operations in a consistent way across replicas 
        // For that we maintain an internal state, based on a CRDT

        // we need to retreat everything in th e current version which is not common to b 
        for (const v of aOnly) {
            console.log('retreat', v)
            retreat(doc, oplog, v)
        }

        // we need to advance everything in the new op which is not common to a
        for (const v of bOnly) {
            console.log('advance', v)
            advance(doc, oplog, v)
        }

        // then we can apply the new operation 
        console.log('apply', lv)
        apply(doc, oplog, lv, snapshot)
        doc.currentVersion = [lv]
    }

    // console.log("Final doc")
    // console.table(doc.items)

    return snapshot  
}

/*
For editor
*/

export class Document {
  oplog: OpLog<string>
  agent: string
  snapshot: string[]
//   branch: Branch<string>

  constructor(agent: string) {
    this.oplog = createOpLog()
    this.agent = agent
    this.snapshot = []
    // this.branch = createBranch()
  }

  check() {
    const actualDoc = replay(this.oplog)
    // if (actualDoc.join('') !== this.branch.snapshot.join('')) throw Error('Document out of sync')
  }

  ins(pos: number, text: string) {
    const inserted = [...text]
    localInsert(this.oplog, this.agent, inserted, pos)
    this.snapshot.splice(pos, 0, ...inserted)
    // this.branch.frontier = this.oplog.frontier.slice()
  }

  del(pos: number, delLen: number) {
    localDelete(this.oplog, this.agent, pos, delLen)
    this.snapshot = replay(this.oplog)
    // this.branch.snapshot.splice(pos, delLen)
    // this.branch.frontier = this.oplog.frontier.slice()
  }

  getString() {
    return this.snapshot.join('')
    // return replay(this.oplog).join('')
  }

  mergeFrom(other: Document) {
    mergeInto(other.oplog, this.oplog)
    console.table(this.oplog.log)
    this.snapshot = replay(this.oplog)
    // checkoutFancy(this.oplog, this.branch)
  }

  reset() {
    this.oplog = createOpLog()
    // this.branch = createBranch()
  }
}



/* 
Part III: Testing  
-----------------------
*/


// const opLog1 = createOpLog<string>()
// const opLog2 = createOpLog<string>()

// localInsert(opLog1, 'A', ['h', 'e', 'l', 'l', 'o'], 0)
// localInsert(opLog2, 'B', ['b', 'a', 'r'], 0)

// mergeInto(opLog1, opLog2)
// mergeInto(opLog2, opLog1)

// console.log(opLog1)

// console.table(opLog1.log)
// // console.table(opLog2.log)

// let res = replay(opLog1)
// console.log(res)

// let res2 = replay(opLog2)
// console.log(res2)

// console.log(res.join('') === res2.join(''))