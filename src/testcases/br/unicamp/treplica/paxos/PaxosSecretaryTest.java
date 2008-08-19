/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2008 Gustavo Maciel Dias Vieira
 *
 * This file is part of Treplica.
 *
 * Treplica is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

package br.unicamp.treplica.paxos;

import java.util.LinkedList;
import java.util.List;

import junit.framework.TestCase;
import br.unicamp.treplica.TreplicaTestUtil;
import br.unicamp.treplica.common.DiskChangeLog;
import br.unicamp.treplica.common.TestChangeLogClient;
import br.unicamp.treplica.common.TestTransportId;
import br.unicamp.treplica.common.TestTransport;
import br.unicamp.treplica.paxos.ledger.GenerateNextClassicBallotNumber;
import br.unicamp.treplica.paxos.ledger.GenerateNextFastBallotNumber;
import br.unicamp.treplica.paxos.ledger.Ledger;
import br.unicamp.treplica.paxos.ledger.LoggingLedger;
import br.unicamp.treplica.paxos.ledger.SetInactiveLastTried;
import br.unicamp.treplica.paxos.ledger.SetInactiveNextBallot;

public class PaxosSecretaryTest extends TestCase {

    private TestTransport t;
    private LinkedList q;
    private Secretary s;
    private String testDir;

    protected void setUp() throws Exception {
        t = new TestTransport();
        q = new LinkedList();
        testDir = TreplicaTestUtil.createTestDirectory();
        assertNotNull(testDir);
        s = new Secretary(10, new DiskChangeLog(testDir), t, q);
    }

    protected void tearDown() {
        assertTrue(TreplicaTestUtil.removeDirectory(testDir));
    }
    
    public void testMessages() throws Exception {
        s.queueMessage("hello1");
        s.queueMessage("hello2", new TestTransportId(2));
        assertNull(t.popMemory());
        s.synchronousFlush();
        assertEquals("hello1", t.popMemory().getPayload());
        assertEquals("hello2", t.popMemory().getPayload());
        assertNull(t.popMemory());
        assertNull(q.peekFirst());
    }

    public void testDeliveries() throws Exception {
        s.queueDelivery("hello1");
        s.queueDelivery("hello2");
        assertNull(q.peekFirst());
        s.synchronousFlush();
        assertEquals("hello1", q.removeFirst());
        assertEquals("hello2", q.removeFirst());
        assertNull(q.peekFirst());
        assertNull(t.popMemory());
    }
    
    public void testUnchangedLedger() throws Exception {
        s.queueMessage("hello1");
        s.queueDelivery("hello2");
        s.synchronousFlush();
        assertEquals("hello1", t.popMemory().getPayload());
        assertEquals("hello2", q.removeFirst());
        TestChangeLogClient client = new TestChangeLogClient();
        new DiskChangeLog(testDir).open(client);
        assertNull(client.lastCheckpoint);
        assertEquals(0, client.changes.size());
    }
    
    public void testLedger1() throws Exception {
        Ledger ledger = s.getLedger();
        ledger.setInactiveLastTried(ledger.generateNextFastBallotNumber());
        
        TestChangeLogClient client = new TestChangeLogClient();
        new DiskChangeLog(testDir).open(client);
        assertNull(client.lastCheckpoint);
        assertEquals(0, client.changes.size());
        
        s.synchronousFlush();
        client = new TestChangeLogClient();
        new DiskChangeLog(testDir).open(client);
        assertNull(client.lastCheckpoint);
        assertEquals(1, client.changes.size());
        List changes = (List) client.changes.get(0);
        assertEquals(2, changes.size());
        assertTrue(changes.get(0) instanceof GenerateNextFastBallotNumber);
        assertTrue(changes.get(1) instanceof SetInactiveLastTried);
    }
    
    public void testLedger2() throws Exception {
        Ledger ledger = s.getLedger();
        ledger.setInactiveLastTried(ledger.generateNextFastBallotNumber());
        s.synchronousFlush();
        ledger.setInactiveNextBallot(ledger.generateNextClassicBallotNumber());
        
        s.synchronousFlush();
        TestChangeLogClient client = new TestChangeLogClient();
        new DiskChangeLog(testDir).open(client);
        assertNull(client.lastCheckpoint);
        assertEquals(2, client.changes.size());
        List changes = (List) client.changes.get(0);
        assertEquals(2, changes.size());
        assertTrue(changes.get(0) instanceof GenerateNextFastBallotNumber);
        assertTrue(changes.get(1) instanceof SetInactiveLastTried);
        changes = (List) client.changes.get(1);
        assertEquals(2, changes.size());
        assertTrue(changes.get(0) instanceof GenerateNextClassicBallotNumber);
        assertTrue(changes.get(1) instanceof SetInactiveNextBallot);
    }
    
    public void testRecovery() throws Exception {
        s = null;
        assertTrue(TreplicaTestUtil.removeDirectory(testDir));
        testDir = TreplicaTestUtil.createTestDirectory();
        assertNotNull(testDir);
        
        LoggingLedger loggingLedger = new LoggingLedger(10);
        BallotNumber ballot = loggingLedger.generateNextFastBallotNumber();
        loggingLedger.setInactiveLastTried(ballot);
        DiskChangeLog log = new DiskChangeLog(testDir);
        log.open(new TestChangeLogClient());
        log.writeChange(loggingLedger.flushLog());
        loggingLedger.setInactiveNextBallot(ballot);
        log.writeChange(loggingLedger.flushLog());

        s = new Secretary(10, new DiskChangeLog(testDir), t, q);
        Ledger ledger = s.getLedger();
        assertEquals(ballot, ledger.getInactiveLastTried());
        assertEquals(ballot, ledger.getInactiveNextBallot());
    }

    public void testTimedMessages() throws Exception {
        s.queueMessage("hello1");
        s.queueMessage("hello2", new TestTransportId(2));
        assertNull(t.popMemory());
        s.flush();
        Thread.sleep(20);
        assertEquals("hello1", t.popMemory().getPayload());
        assertEquals("hello2", t.popMemory().getPayload());
        assertNull(t.popMemory());
        assertNull(q.peekFirst());
    }

    public void testTimedDeliveries() throws Exception {
        s.queueDelivery("hello1");
        s.queueDelivery("hello2");
        assertNull(q.peekFirst());
        s.flush();
        Thread.sleep(20);
        assertEquals("hello1", q.removeFirst());
        assertEquals("hello2", q.removeFirst());
        assertNull(q.peekFirst());
        assertNull(t.popMemory());
    }

    public void testTimedLedger() throws Exception {
        Ledger ledger = s.getLedger();
        BallotNumber ballot = ledger.generateNextFastBallotNumber();
        ledger.setInactiveLastTried(ballot);
        
        Secretary probe = new Secretary(10, new DiskChangeLog(testDir), t, q);
        ledger = probe.getLedger();
        assertNull(ledger.getInactiveLastTried());
        s.flush();
        Thread.sleep(20);
        probe = new Secretary(10, new DiskChangeLog(testDir), t, q);
        ledger = probe.getLedger();
        assertEquals(ballot, ledger.getInactiveLastTried());
        assertNull(t.popMemory());
        assertNull(q.peekFirst());
    }

    public void testTimedAll() throws Exception {
        Ledger ledger = s.getLedger();
        BallotNumber ballot = ledger.generateNextFastBallotNumber();
        ledger.setInactiveLastTried(ballot);
        s.queueMessage("send");
        s.queueDelivery("delivery");
        
        Secretary probe = new Secretary(10, new DiskChangeLog(testDir), t, q);
        ledger = probe.getLedger();
        assertNull(ledger.getInactiveLastTried());
        assertNull(t.popMemory());
        assertNull(q.peekFirst());
        s.flush();
        Thread.sleep(20);
        probe = new Secretary(10, new DiskChangeLog(testDir), t, q);
        ledger = probe.getLedger();
        assertEquals(ballot, ledger.getInactiveLastTried());
        assertEquals("send", t.popMemory().getPayload());
        assertEquals("delivery", q.removeFirst());
    }

}
