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

import java.io.IOException;
import java.util.List;

import junit.framework.TestCase;
import br.unicamp.treplica.TreplicaTestUtil;
import br.unicamp.treplica.common.ChangeLog;
import br.unicamp.treplica.common.DiskChangeLog;
import br.unicamp.treplica.common.TestChangeLogClient;
import br.unicamp.treplica.common.TestProcessId;
import br.unicamp.treplica.paxos.ledger.GenerateNextClassicBallotNumber;
import br.unicamp.treplica.paxos.ledger.GenerateNextFastBallotNumber;
import br.unicamp.treplica.paxos.ledger.Ledger;
import br.unicamp.treplica.paxos.ledger.LoggingLedger;
import br.unicamp.treplica.paxos.ledger.SetInactiveLastTried;
import br.unicamp.treplica.paxos.ledger.SetInactiveNextBallot;

public class PaxosDiskScribeTest extends TestCase {

    private String testDir;
    
    protected void setUp() throws IOException {
        testDir = TreplicaTestUtil.createTestDirectory();
        assertNotNull(testDir);
    }
    
    protected void tearDown() {
        assertTrue(TreplicaTestUtil.removeDirectory(testDir));
    }

    public void testEmptyFlush() throws Exception {
        Scribe scribe = new StableScribe(new TestProcessId(10), testDir);
        scribe.writeChanges(scribe.flushChanges());
        TestChangeLogClient client = new TestChangeLogClient();
        DiskChangeLog log = new DiskChangeLog();
        log.initChangeLog(testDir, client);
        assertNull(client.lastCheckpoint);
        assertEquals(0, client.changes.size());
    }
    
    public void testFlushChanges1() throws Exception {
        Scribe scribe = new StableScribe(new TestProcessId(10), testDir);
        Ledger ledger = scribe.getLedger();
        ledger.setInactiveLastTried(ledger.generateNextFastBallotNumber());
        
        TestChangeLogClient client = new TestChangeLogClient();
        DiskChangeLog aLog = new DiskChangeLog();
        aLog.initChangeLog(testDir, client);
        assertNull(client.lastCheckpoint);
        assertEquals(0, client.changes.size());
        
        scribe.writeChanges(scribe.flushChanges());
        client = new TestChangeLogClient();
        DiskChangeLog bLog = new DiskChangeLog();
        bLog.initChangeLog(testDir, client);
        assertNull(client.lastCheckpoint);
        assertEquals(1, client.changes.size());
        List changes = (List) client.changes.get(0);
        assertEquals(2, changes.size());
        assertTrue(changes.get(0) instanceof GenerateNextFastBallotNumber);
        assertTrue(changes.get(1) instanceof SetInactiveLastTried);
    }
    
    public void testFlushChanges2() throws Exception {
        Scribe scribe = new StableScribe(new TestProcessId(10), testDir);
        Ledger ledger = scribe.getLedger();
        ledger.setInactiveLastTried(ledger.generateNextFastBallotNumber());
        scribe.writeChanges(scribe.flushChanges());
        ledger.setInactiveNextBallot(ledger.generateNextClassicBallotNumber());
        
        scribe.writeChanges(scribe.flushChanges());
        TestChangeLogClient client = new TestChangeLogClient();
        DiskChangeLog aLog = new DiskChangeLog();
        aLog.initChangeLog(testDir, client);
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
    
    public void testFlushChanges3() throws Exception {
        Scribe scribe = new StableScribe(new TestProcessId(10), testDir);
        Ledger ledger = scribe.getLedger();
        ledger.setInactiveLastTried(ledger.generateNextFastBallotNumber());
        List changes = scribe.flushChanges();
        ledger.setInactiveNextBallot(ledger.generateNextClassicBallotNumber());
        
        changes.addAll(scribe.flushChanges());
        scribe.writeChanges(changes);
        TestChangeLogClient client = new TestChangeLogClient();
        DiskChangeLog aLog = new DiskChangeLog();
        aLog.initChangeLog(testDir, client);
        assertNull(client.lastCheckpoint);
        assertEquals(1, client.changes.size());
        changes = (List) client.changes.get(0);
        assertEquals(4, changes.size());
        assertTrue(changes.get(0) instanceof GenerateNextFastBallotNumber);
        assertTrue(changes.get(1) instanceof SetInactiveLastTried);
        assertTrue(changes.get(2) instanceof GenerateNextClassicBallotNumber);
        assertTrue(changes.get(3) instanceof SetInactiveNextBallot);
    }
    
    public void testRecoveryChanges() throws Exception {
        LoggingLedger loggingLedger = new LoggingLedger(new TestProcessId(10));
        BallotNumber ballot = loggingLedger.generateNextFastBallotNumber();
        loggingLedger.setInactiveLastTried(ballot);
        DiskChangeLog log = new DiskChangeLog();
        log.initChangeLog(testDir, new TestChangeLogClient());
        log.writeChange(loggingLedger.flushLog());
        loggingLedger.setInactiveNextBallot(ballot);
        log.writeChange(loggingLedger.flushLog());

        Scribe scribe = new StableScribe(new TestProcessId(10), testDir);
        Ledger ledger = scribe.getLedger();
        assertEquals(ballot, ledger.getInactiveLastTried());
        assertEquals(ballot, ledger.getInactiveNextBallot());
    }

}
