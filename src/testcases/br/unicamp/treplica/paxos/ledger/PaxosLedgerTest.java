/*
 * Treplica - Paxos-based Replication Middleware
 *
 * Copyright © 2010-2022 Gustavo Maciel Dias Vieira
 * Copyright © 2015 Vinícius A. Reis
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

package br.unicamp.treplica.paxos.ledger;

import static org.junit.Assert.assertThrows;

import br.unicamp.treplica.paxos.BallotNumber;
import br.unicamp.treplica.paxos.Proposal;
import br.unicamp.treplica.paxos.Vote;
import junit.framework.TestCase;

public class PaxosLedgerTest extends TestCase {

    Ledger l;
    
    @Override
    protected void setUp() {
        l = new TransientLedger(1);
    }
    
    public void testZeroTime() throws Exception {
        long t0 = l.getZeroTime();
        Thread.sleep(20);
        long t1 = l.getZeroTime();
        
        assertEquals(t0, t1);
    }

    public void testGenerateBallot() {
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
        BallotNumber b1 = new BallotNumber(1, 7);
        BallotNumber b2 = new BallotNumber(2, 23);
        
        l.ensureHigherBallotNumber(b1);
        assertTrue(b1.compareTo(l.generateNextClassicBallotNumber()) < 0);
        l.ensureHigherBallotNumber(b2);
        assertTrue(b2.compareTo(l.generateNextClassicBallotNumber()) < 0);
    }

    public void testLastTried() {
        BallotNumber b1 = new BallotNumber(1, 23);
        BallotNumber b2 = new BallotNumber(1, 42);
        
        l.setLastTried(1, b1);
        assertEquals(b1, l.getLastTried(1));
        l.setLastTried(1, b2);
        assertEquals(b2, l.getLastTried(1));
        assertNull(l.getLastTried(3));
        assertThrows(IndexOutOfBoundsException.class, () -> {
            l.setLastTried(-10, b1);
        });
        assertThrows(IndexOutOfBoundsException.class, () -> {
            l.getLastTried(-10);
        });
    }
    
    public void testInactiveLastTried() {
        BallotNumber b1 = new BallotNumber(1, 23);
        BallotNumber b2 = new BallotNumber(1, 42);

        l.setInactiveLastTried(b1);
        assertEquals(b1, l.getInactiveLastTried());
        assertEquals(b1, l.getLastTried(1));
        assertEquals(b1, l.getLastTried(2));
        l.setLastTried(1, b1);
        l.setInactiveLastTried(b2);
        assertEquals(b2, l.getInactiveLastTried());
        assertEquals(b1, l.getLastTried(1));
        assertEquals(b2, l.getLastTried(2));
        assertEquals(b2, l.getLastTried(3));
    }
    
    public void testNextBallot() {
        BallotNumber b1 = new BallotNumber(1, 23);
        BallotNumber b2 = new BallotNumber(1, 42);
        
        l.setNextBallot(1, b1);
        assertEquals(b1, l.getNextBallot(1));
        l.setNextBallot(1, b2);
        assertEquals(b2, l.getNextBallot(1));
        assertNull(l.getNextBallot(3));
        assertThrows(IndexOutOfBoundsException.class, () -> {
            l.setNextBallot(-10, b1);
        });
        assertThrows(IndexOutOfBoundsException.class, () -> {
            l.getNextBallot(-10);
        });
    }
    
    public void testInactiveNextBallot() {
        BallotNumber b1 = new BallotNumber(1, 23);
        BallotNumber b2 = new BallotNumber(1, 42);

        l.setInactiveNextBallot(b1);
        assertEquals(b1, l.getInactiveNextBallot());
        assertEquals(b1, l.getNextBallot(1));
        assertEquals(b1, l.getNextBallot(2));
        l.setNextBallot(1, b1);
        l.setInactiveNextBallot(b2);
        assertEquals(b2, l.getInactiveNextBallot());
        assertEquals(b1, l.getNextBallot(1));
        assertEquals(b2, l.getNextBallot(2));
        assertEquals(b2, l.getNextBallot(3));
    }

    public void testPrevVote() {
        BallotNumber b = new BallotNumber(1, 23);
        Vote v1 = new Vote(b, new Proposal(1, new byte[][] {{69}}));
        Vote v2 = new Vote(b, new Proposal(2, new byte[][] {{42}}));

        l.setPrevVote(1, v1);
        assertEquals(v1, l.getPrevVote(1));
        l.setPrevVote(1, v2);
        assertEquals(v2, l.getPrevVote(1));
        assertNull(l.getPrevVote(2));
        assertThrows(IndexOutOfBoundsException.class, () -> {
            l.setPrevVote(-10, v1);
        });
        assertThrows(IndexOutOfBoundsException.class, () -> {
            l.getPrevVote(-10);
        });
    }
    
    public void testReadWrite() {
        Proposal p1 = new Proposal(1, new byte[][] {{69}});
        Proposal p2 = new Proposal(2, new byte[][] {{42}});
        
        l.write(1, p1);
        assertEquals(p1, l.read(1));
        l.write(1, p2);
        assertEquals(p2, l.read(1));
        l.write(1, null);
        assertNull(l.read(1));
        assertNull(l.read(0));
        assertNull(l.read(3));
        assertThrows(IndexOutOfBoundsException.class, () -> {
            l.write(-10, p1);
        });
        assertThrows(IndexOutOfBoundsException.class, () -> {
            l.read(-10);
        });
    }

    public void testActive() {
        assertFalse(l.isActive(1));
        l.setNextBallot(2, null);
        assertFalse(l.isActive(1));
        l.setNextBallot(1, null);
        assertTrue(l.isActive(1));
        assertThrows(IndexOutOfBoundsException.class, () -> {
            l.isActive(-10);
        });
    }

    public void testDecided() {
        Proposal p = new Proposal(1, new byte[][] {{69}});

        assertFalse(l.isDecided(1));
        l.write(1, p);
        assertTrue(l.isDecided(1));
        l.setNextBallot(2, null);
        assertFalse(l.isDecided(2));
        l.write(2, null);
        assertTrue(l.isDecided(2));
        assertThrows(IndexOutOfBoundsException.class, () -> {
            l.isDecided(-10);
        });
    }

    public void testPresentDefault() {
        assertFalse(l.isPresent(-1));
        assertTrue(l.isPresent(0));
        assertTrue(l.isPresent(10));
    }

    public void testEraseAndPresent() {
        BallotNumber b = new BallotNumber(1, 23);
        Vote v1 = new Vote(b, new Proposal(1, new byte[][] {{69}}));

        l.setPrevVote(3, v1);
        l.write(10, null);
        l.erase(6);
        assertFalse(l.isPresent(4));
        assertFalse(l.isPresent(5));
        assertTrue(l.isPresent(6));
        assertTrue(l.isPresent(7));
        assertThrows(IndexOutOfBoundsException.class, () -> {
            l.getPrevVote(3);
        });
        assertThrows(IndexOutOfBoundsException.class, () -> {
            l.setPrevVote(3, null);
        });
    }

    public void testEraseBounds() {
        l.setPrevVote(10, null);
        l.erase(5);
        assertFalse(l.isPresent(4));
        assertTrue(l.isPresent(5));
        assertTrue(l.isPresent(20));
        l.erase(11);
        assertFalse(l.isPresent(10));
        assertTrue(l.isPresent(11));
        l.erase(15);
        assertFalse(l.isPresent(10));
        assertFalse(l.isPresent(14));
        assertTrue(l.isPresent(15));
        assertTrue(l.isPresent(20));
    }

    public void testEraseErased() {
        l.setPrevVote(10, null);
        l.erase(5);
        l.erase(2);
        assertFalse(l.isPresent(4));
        assertTrue(l.isPresent(5));
        assertTrue(l.isPresent(20));
    }

    public void testLastActive() {
        Proposal p = new Proposal(1, new byte[][] {{69}});

        assertEquals(Ledger.NULL_COUNTER, l.lastActiveDecree());
        l.setNextBallot(2, null);
        assertEquals(2, l.lastActiveDecree());
        l.write(2, p);
        assertEquals(2, l.lastActiveDecree());
        l.setLastTried(4, null);
        assertEquals(4, l.lastActiveDecree());
        l.write(6, p);
        assertEquals(6, l.lastActiveDecree());
        l.setPrevVote(8, null);
        assertEquals(8, l.lastActiveDecree());
        l.read(23);
        l.getNextBallot(23);
        l.getLastTried(23);
        l.getPrevVote(23);
        assertEquals(8, l.lastActiveDecree());
    }

    public void testLastActiveAfterErase() {
        l.setPrevVote(10, null);
        assertEquals(10, l.lastActiveDecree());
        l.erase(5);
        assertEquals(10, l.lastActiveDecree());
        l.erase(11);
        assertEquals(10, l.lastActiveDecree());
        l.erase(20);
        assertEquals(19, l.lastActiveDecree());
        l.setPrevVote(30, null);
        assertEquals(30, l.lastActiveDecree());
    }

    public void testFirstUndecidedDecree() {
        Proposal p = new Proposal(1, new byte[][] {{69}});
        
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
    
    public void testFirstUndecidedDecreeAfterErase() {
        Proposal p = new Proposal(1, new byte[][] {{69}});

        l.write(Ledger.FIRST_COUNTER, p);
        l.write(Ledger.FIRST_COUNTER + 1, p);
        l.write(Ledger.FIRST_COUNTER + 2, p);
        assertEquals(Ledger.FIRST_COUNTER + 3, l.firstUndecidedDecree());
        l.erase(Ledger.FIRST_COUNTER + 2);
        assertEquals(Ledger.FIRST_COUNTER + 3, l.firstUndecidedDecree());
        l.erase(Ledger.FIRST_COUNTER + 3);
        assertEquals(Ledger.FIRST_COUNTER + 3, l.firstUndecidedDecree());
        l.erase(10);
        assertEquals(10, l.firstUndecidedDecree());
        l.write(10, p);
        assertEquals(11, l.firstUndecidedDecree());
    }

    public void testLastDecidedDecree() {
        Proposal p = new Proposal(1, new byte[][] {{69}});
        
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

    public void testLastDecidedAfterErase() {
        Proposal p = new Proposal(1, new byte[][] {{69}});

        l.write(10, p);
        assertEquals(10, l.lastDecidedDecree());
        l.erase(5);
        assertEquals(10, l.lastDecidedDecree());
        l.erase(11);
        assertEquals(10, l.lastDecidedDecree());
        l.erase(20);
        assertEquals(19, l.lastDecidedDecree());
        l.write(30, p);
        assertEquals(30, l.lastDecidedDecree());
    }
}
