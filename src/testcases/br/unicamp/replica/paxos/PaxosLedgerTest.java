/*
 * Replica - A Replicated Objects Testbed
 *
 * Copyright © 2006 Gustavo Maciel Dias Vieira
 *
 * This file is part of Replica.
 *
 * Replica is free software; you can redistribute it and/or modify it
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

package br.unicamp.replica.paxos;

import junit.framework.TestCase;
import br.unicamp.replica.common.TestProcessId;

public class PaxosLedgerTest extends TestCase {

    protected void setUp() {
    }

    public void testBallot() {
        Ballot b1 = new Ballot(new TestProcessId(1), 23);
        Ballot b2 = new Ballot(new TestProcessId(1), 5);
        Ballot b3 = new Ballot(new TestProcessId(2), 23);
        Ballot b4 = new Ballot(new TestProcessId(1), 23);
        Ballot b5 = new Ballot(new TestProcessId(3), 7);
        
        assertTrue(b1.equals(b4));
        assertFalse(b1.equals(b2));
        assertFalse(b1.equals(b3));
        assertEquals(0, b1.compareTo(b4));
        assertTrue(b1.compareTo(b2) > 0);
        assertTrue(b1.compareTo(b3) < 0);
        assertTrue(b1.compareTo(b5) > 0);
    }

    public void testGenerateBallot() {
        Ledger l = new Ledger(new TestProcessId(1));
        Ballot b1 = l.generateNextBallotNumber();
        Ballot b2 = l.generateNextBallotNumber();
        
        assertTrue(b1.compareTo(b2) < 0);
    }
    
    public void testGenerateBallotWithReference() {
        Ledger l = new Ledger(new TestProcessId(1));
        Ballot b1 = new Ballot(new TestProcessId(3), 7);
        Ballot b2 = new Ballot(new TestProcessId(2), 23);
        
        assertTrue(b1.compareTo(l.generateNextBallotNumber(b1)) < 0);
        assertTrue(b2.compareTo(l.generateNextBallotNumber(b2)) < 0);
    }

    public void testLastTried() {
        Ledger l = new Ledger(new TestProcessId(1));
        Ballot b1 = new Ballot(new TestProcessId(1), 23);
        Ballot b2 = new Ballot(new TestProcessId(1), 42);
        
        l.setLastTried(1, b1);
        assertEquals(b1, l.getLastTried(1));
        l.setLastTried(1, b2);
        assertEquals(b2, l.getLastTried(1));
        assertNull(l.getLastTried(3));
    }
    
    public void testInactiveLastTried() {
        Ledger l = new Ledger(new TestProcessId(1));
        Ballot b1 = new Ballot(new TestProcessId(1), 23);
        Ballot b2 = new Ballot(new TestProcessId(1), 42);

        l.setInactiveLastTried(b1);
        assertEquals(b1, l.getInactiveLastTried());
        assertEquals(b1, l.getLastTried(1));
        l.setInactiveLastTried(b2);
        assertEquals(b2, l.getInactiveLastTried());
        assertEquals(b1, l.getLastTried(1));
        assertEquals(b2, l.getLastTried(2));
    }
}
