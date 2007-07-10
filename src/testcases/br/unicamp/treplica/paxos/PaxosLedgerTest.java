/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2007 Gustavo Maciel Dias Vieira
 *
 * This file is part of Treplica.
 *
 * Treplica is free software; you can redistribute it and/or modify it
 * under the terms of the GNU General Public License as published by the
 * Free Software Foundation; either version 2 of the License, or (at
 * your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
 * General Public License for more details.
 *
 * You should have received a copy of the GNU General Public
 * License along with this program; if not, write to the
 * Free Software Foundation, Inc., 59 Temple Place - Suite 330,
 * Boston, MA 02111-1307, USA.
 */

package br.unicamp.treplica.paxos;

import junit.framework.TestCase;
import br.unicamp.treplica.common.TestProcessId;
import br.unicamp.treplica.paxos.BallotNumber;
import br.unicamp.treplica.paxos.Ledger;
import br.unicamp.treplica.paxos.Proposal;
import br.unicamp.treplica.paxos.Vote;

public class PaxosLedgerTest extends TestCase {

    protected void setUp() {
    }

    public void testBallot() {
        BallotNumber b1 = new BallotNumber(new TestProcessId(1), 23);
        BallotNumber b2 = new BallotNumber(new TestProcessId(1), 5);
        BallotNumber b3 = new BallotNumber(new TestProcessId(2), 23);
        BallotNumber b4 = new BallotNumber(new TestProcessId(1), 23);
        BallotNumber b5 = new BallotNumber(new TestProcessId(3), 7);
        
        assertTrue(b1.equals(b4));
        assertTrue(b1.hashCode() == b4.hashCode());
        assertFalse(b1.equals(b2));
        assertFalse(b1.hashCode() == b2.hashCode());
        assertFalse(b1.equals(b3));
        assertFalse(b1.hashCode() == b3.hashCode());
        assertEquals(0, b1.compareTo(b4));
        assertTrue(b1.compareTo(b2) > 0);
        assertTrue(b2.compareTo(b1) < 0);
        assertTrue(b1.compareTo(b3) < 0);
        assertTrue(b3.compareTo(b1) > 0);
        assertTrue(b1.compareTo(b5) > 0);
        assertTrue(b5.compareTo(b1) < 0);
    }

    public void testBallotFast() {
        BallotNumber b1 = new BallotNumber(new TestProcessId(1), 23, true);
        BallotNumber b2 = new BallotNumber(new TestProcessId(1), 23, false);
        BallotNumber b3 = new BallotNumber(new TestProcessId(1), 23, true);
        
        assertTrue(b1.equals(b3));
        assertTrue(b1.hashCode() == b3.hashCode());
        assertFalse(b1.equals(b2));
        assertFalse(b1.hashCode() == b2.hashCode());
        assertEquals(0, b1.compareTo(b3));
        assertTrue(b1.compareTo(b2) < 0);
        assertTrue(b2.compareTo(b1) > 0);
    }
    
    public void testGenerateBallot() {
        Ledger l = new Ledger(new TestProcessId(1));
        BallotNumber b1 = l.generateNextClassicBallotNumber();
        BallotNumber b2 = l.generateNextClassicBallotNumber();
        BallotNumber b3 = l.generateNextFastBallotNumber();
        
        assertFalse(b1.isFast());
        assertFalse(b2.isFast());
        assertTrue(b3.isFast());
        assertTrue(b1.compareTo(b2) < 0);
        assertTrue(b2.compareTo(b3) < 0);
    }
    
    public void testGenerateBallotWithReference() {
        Ledger l = new Ledger(new TestProcessId(1));
        BallotNumber b1 = new BallotNumber(new TestProcessId(3), 7);
        BallotNumber b2 = new BallotNumber(new TestProcessId(2), 23);
        
        l.ensureHigherBallotNumber(b1);
        assertTrue(b1.compareTo(l.generateNextClassicBallotNumber()) < 0);
        l.ensureHigherBallotNumber(b2);
        assertTrue(b2.compareTo(l.generateNextClassicBallotNumber()) < 0);
    }

    public void testLastTried() {
        Ledger l = new Ledger(new TestProcessId(1));
        BallotNumber b1 = new BallotNumber(new TestProcessId(1), 23);
        BallotNumber b2 = new BallotNumber(new TestProcessId(1), 42);
        
        l.setLastTried(1, b1);
        assertEquals(b1, l.getLastTried(1));
        l.setLastTried(1, b2);
        assertEquals(b2, l.getLastTried(1));
        assertNull(l.getLastTried(3));
    }
    
    public void testInactiveLastTried() {
        Ledger l = new Ledger(new TestProcessId(1));
        BallotNumber b1 = new BallotNumber(new TestProcessId(1), 23);
        BallotNumber b2 = new BallotNumber(new TestProcessId(1), 42);

        l.setInactiveLastTried(b1);
        assertEquals(b1, l.getInactiveLastTried());
        assertEquals(b1, l.getLastTried(1));
        l.setInactiveLastTried(b2);
        assertEquals(b2, l.getInactiveLastTried());
        assertEquals(b1, l.getLastTried(1));
        assertEquals(b2, l.getLastTried(2));
    }
    
    public void testNextBallot() {
        Ledger l = new Ledger(new TestProcessId(1));
        BallotNumber b1 = new BallotNumber(new TestProcessId(1), 23);
        BallotNumber b2 = new BallotNumber(new TestProcessId(1), 42);
        
        l.setNextBallot(1, b1);
        assertEquals(b1, l.getNextBallot(1));
        l.setNextBallot(1, b2);
        assertEquals(b2, l.getNextBallot(1));
        assertNull(l.getNextBallot(3));
    }
    
    public void testInactiveNextBallot() {
        Ledger l = new Ledger(new TestProcessId(1));
        BallotNumber b1 = new BallotNumber(new TestProcessId(1), 23);
        BallotNumber b2 = new BallotNumber(new TestProcessId(1), 42);

        l.setInactiveNextBallot(b1);
        assertEquals(b1, l.getInactiveNextBallot());
        assertEquals(b1, l.getNextBallot(1));
        l.setInactiveNextBallot(b2);
        assertEquals(b2, l.getInactiveNextBallot());
        assertEquals(b1, l.getNextBallot(1));
        assertEquals(b2, l.getNextBallot(2));
    }

    public void testPrevVote() {
        Ledger l = new Ledger(new TestProcessId(1));
        BallotNumber b = new BallotNumber(new TestProcessId(1), 23);
        Vote v1 = new Vote(b, new Proposal(new TestProcessId(2), 1, new Integer(666)));
        Vote v2 = new Vote(b, new Proposal(new TestProcessId(3), 1, new Integer(42)));
        
        l.setPrevVote(1, v1);
        assertNull(l.getPrevVote(1));
        l.setNextBallot(1, b);
        assertNull(l.getPrevVote(1));
        l.setPrevVote(1, v1);
        assertEquals(v1, l.getPrevVote(1));
        l.setPrevVote(1, v2);
        assertEquals(v2, l.getPrevVote(1));
    }
    
    public void testReadWrite() {
        Ledger l = new Ledger(new TestProcessId(1));
        Proposal p1 = new Proposal(new TestProcessId(2), 1, new Integer(666));
        Proposal p2 = new Proposal(new TestProcessId(3), 1, new Integer(42));
        
        l.write(1, p1);
        assertEquals(p1, l.read(1));
        l.write(1, p2);
        assertEquals(p2, l.read(1));
        l.write(1, null);
        assertNull(l.read(1));
        assertNull(l.read(0));
        assertNull(l.read(3));
    }

    public void testActive() {
        Ledger l = new Ledger(new TestProcessId(1));

        assertFalse(l.isActive(1));
        l.setNextBallot(2, null);
        assertFalse(l.isActive(1));
        l.setNextBallot(1, null);
        assertTrue(l.isActive(1));
    }

    public void testDecided() {
        Ledger l = new Ledger(new TestProcessId(1));
        Proposal p = new Proposal(new TestProcessId(2), 1, new Integer(666));

        assertFalse(l.isDecided(1));
        l.write(1, p);
        assertTrue(l.isDecided(1));
        l.setNextBallot(2, null);
        assertFalse(l.isDecided(2));
        l.write(2, null);
        assertTrue(l.isDecided(2));
    }

    public void testLastActive() {
        Ledger l = new Ledger(new TestProcessId(1));
        Proposal p = new Proposal(new TestProcessId(2), 1, new Integer(666));

        assertEquals(Ledger.NULL_COUNTER, l.lastActiveDecree());
        l.setNextBallot(2, null);
        assertEquals(2, l.lastActiveDecree());
        l.write(2, p);
        assertEquals(2, l.lastActiveDecree());
        l.setLastTried(4, null);
        assertEquals(4, l.lastActiveDecree());
        l.write(6, p);
        assertEquals(6, l.lastActiveDecree());
        l.read(23);
        l.setPrevVote(23, null);
        l.getPrevVote(23);
        assertEquals(6, l.lastActiveDecree());
    }
    
    public void testFirstUndecidedDecree() {
        Ledger l = new Ledger(new TestProcessId(1));
        Proposal p = new Proposal(new TestProcessId(2), 1, new Integer(666));
        
        assertEquals(Ledger.FIRST_COUNTER, l.firstUndecidedDecree());
        l.setNextBallot(Ledger.FIRST_COUNTER + 2, null);
        assertEquals(Ledger.FIRST_COUNTER, l.firstUndecidedDecree());
        l.write(Ledger.FIRST_COUNTER + 2, p);
        assertEquals(Ledger.FIRST_COUNTER, l.firstUndecidedDecree());
        l.write(Ledger.FIRST_COUNTER, p);
        assertEquals(Ledger.FIRST_COUNTER + 1, l.firstUndecidedDecree());
        l.write(Ledger.FIRST_COUNTER + 1, p);
        assertEquals(Ledger.FIRST_COUNTER + 3, l.firstUndecidedDecree());
    }
    
    public void testLastDecidedDecree() {
        Ledger l = new Ledger(new TestProcessId(1));
        Proposal p = new Proposal(new TestProcessId(2), 1, new Integer(666));
        
        assertEquals(Ledger.NULL_COUNTER, l.lastDecidedDecree());
        l.setNextBallot(Ledger.FIRST_COUNTER + 2, null);
        assertEquals(Ledger.NULL_COUNTER, l.lastDecidedDecree());
        l.write(Ledger.FIRST_COUNTER + 2, p);
        assertEquals(Ledger.FIRST_COUNTER + 2, l.lastDecidedDecree());
        l.write(Ledger.FIRST_COUNTER, p);
        assertEquals(Ledger.FIRST_COUNTER + 2, l.lastDecidedDecree());
        l.write(Ledger.FIRST_COUNTER + 4, p);
        assertEquals(Ledger.FIRST_COUNTER + 4, l.lastDecidedDecree());
    }
}
