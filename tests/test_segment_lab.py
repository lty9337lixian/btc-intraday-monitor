"""Specification checks. No live schema, files, connections, scheduler or production state."""
from unittest import TestCase
from monitor.phase5f.segment_lab import Log,Receipt,Batch,DAY,measure,entries,restore,ROOT

A=(1,DAY-4,7)
C=(3,DAY-2,9)
B=(2,DAY-3,8)


def example():
    log=Log().stage("spot",DAY-3,(A,)).publish(DAY-2)
    log=log.stage("spot",DAY,(C,)).publish(DAY+1)
    return log.stage("spot",DAY+2,(B,),fill=True).publish(DAY+3).seal()


class SegmentLab(TestCase):
    def test_midnight_by_receipt_not_event_or_publication(self):
        log=Log().stage("spot",DAY-1,(A,B)).publish(DAY+1)
        next_=log.stage("spot",DAY+2,(C,))
        self.assertEqual(len(next_.sealed),1)
        self.assertEqual(next_.view("spot",DAY),((),()))
        self.assertEqual(next_.view("spot",DAY+1),((A,B),()))
        self.assertEqual(next_.publish(DAY+3).view("spot",DAY+3),((A,B,C),()))

    def test_no_read_or_seal_before_publication(self):
        p=Log().stage("spot",DAY,(A,C))
        self.assertEqual(p.view("spot",DAY+500),((),()))
        with self.assertRaises(ValueError):p.seal()
        with self.assertRaises(ValueError):p.stage("perp",DAY+30,(A,))
        with self.assertRaises(ValueError):p.publish(DAY-1)
        after=p.publish(DAY+50)
        self.assertEqual(after.view("spot",DAY+49),((),()))
        self.assertEqual(after.view("spot",DAY+50),((A,C),((2,2),)))
        self.assertIs(after.stage("spot",DAY+51,(A,C)),after)

    def test_repair_never_changes_original(self):
        x=example()
        for t in (DAY+1,DAY+3,DAY+10):
            self.assertEqual(x.view("spot",t),((A,C),((2,2),)))
        self.assertEqual(x.view("spot",DAY+2,with_fills=True),((A,C),((2,2),)))
        self.assertEqual(x.view("spot",DAY+3,with_fills=True),((A,B,C),()))
        self.assertEqual(restore(x.sealed,x.anchor()),x)
        with self.assertRaises(ValueError):x.stage("spot",DAY+5,((4,DAY+1,1),),fill=True)

    def test_overlap_market_and_conflict(self):
        x=example()
        self.assertIs(x.stage("spot",DAY+4,(A,C)),x)
        with self.assertRaises(ValueError):x.stage("spot",DAY+4,((1,DAY-4,12),))
        y=x.stage("perp",DAY+4,((1,DAY,12),)).publish(DAY+5)
        self.assertEqual(y.view("perp",DAY+9),(((1,DAY,12),),()))
        self.assertEqual(y.view("spot",DAY+9),x.view("spot",DAY+9))
        z=x.stage("spot",DAY+5,(C,(4,DAY,1))).publish(DAY+5)
        self.assertEqual(len(z.view("spot",DAY+6)[0]),3)

    def test_repaired_id_does_not_consume_late_original(self):
        x=example()
        for y in (x,restore(x.sealed,x.anchor())):
            for rows in ((B,), (B,(4,DAY,11)), (A,B,C)):
                with self.assertRaisesRegex(ValueError,"provenance"):y.stage("spot",DAY+4,rows)
            with self.assertRaisesRegex(ValueError,"provenance"):y.stage("spot",DAY+4,(A,),fill=True)
            self.assertIs(y.stage("spot",DAY+4,(A,C)),y)
            self.assertIs(y.stage("spot",DAY+4,(B,),fill=True),y)
            self.assertEqual(y.view("spot",DAY+5),((A,C),((2,2),)))

    def test_knowledge_time_and_serial_retry_scope(self):
        log=Log().stage("perp",100,((1,1100,9),)).publish(100)
        self.assertEqual(log.view("perp",100),(((1,1100,9),),()))
        same=log.stage("perp",300,((1,1100,9),))
        self.assertIs(log,same)
        self.assertEqual(same.stage("perp",200,((2,1111,10),)).publish(250).active[-1].ready,250)

    def test_no_backdating_unbounded_or_ambiguous_fill(self):
        log=Log().stage("spot",DAY,(A,C)).publish(DAY)
        for rows in ((B,),((4,DAY-3,8),),((4,DAY+1001,9),),(A,A),(C,A),((True,DAY,12),),()):
            with self.assertRaises(ValueError):log.stage("spot",DAY,rows)
        for rows in (((2,DAY,12),),((4,DAY,12),)):
            with self.assertRaises(ValueError):log.stage("spot",DAY,rows,fill=True)
        with self.assertRaises(ValueError):log.stage("spot",DAY-1,(A,))
        with self.assertRaises(ValueError):log.stage("unknown",DAY,(A,))

    def test_reserve_complete_batch_or_reject(self):
        limit=measure((Batch("spot",DAY,2**63-1,(A,)),))
        with self.assertRaises(ValueError):Log(limit-1).stage("spot",DAY,(A,))
        log=Log(limit).stage("spot",DAY,(A,)).publish(DAY)
        with self.assertRaises(ValueError):log.stage("spot",DAY,(B,C))
        y=log.stage("spot",DAY,(B,)).publish(DAY).seal()
        self.assertEqual(len(y.sealed),2)
        self.assertEqual(restore(y.sealed,y.anchor(),limit),y)
        self.assertEqual(log.view("spot",DAY),((A,),()))

    def test_no_reordering_truncation_or_replacement(self):
        x=example()
        a,b=x.sealed
        bad=entries(1,ROOT,(a.batches[0]._replace(ready=DAY),))
        other=entries(2,bad.sha,b.batches)
        for segments in ((a,),(),(a,b,b),(b,a),(a,b._replace(sha=ROOT)),(bad,b),(bad,other)):
            with self.assertRaises(ValueError):restore(segments,x.anchor())
        with self.assertRaises(ValueError):restore(x.sealed,Receipt(2,ROOT))
        self.assertEqual(restore((a,),Receipt(1,a.sha)).sealed,(a,))

    def test_matching_digests_do_not_excuse_invalid_structure(self):
        a,b=example().sealed
        for batches in ((a.batches[0],b.batches[0]),(a.batches[0],)*2,
                        (a.batches[0]._replace(ready=None),),()):
            bad=entries(1,ROOT,batches)
            with self.assertRaises(ValueError):restore((bad,),Receipt(1,bad.sha))

    def test_open_tail_not_mistaken_for_sealed_history(self):
        x=example()
        y=x.stage("perp",DAY+4,(A,)).publish(DAY+4)
        self.assertEqual(restore(y.sealed,y.anchor()),x)
        self.assertNotEqual(x,y)
        self.assertEqual(y.seal().seal(),y.seal())
        self.assertEqual(restore(y.seal().sealed,y.seal().anchor()),y.seal())
