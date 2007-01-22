/*
 * Replica - A Replicated Objects Testbed
 *
 * Copyright © 2007 Gustavo Maciel Dias Vieira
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

import java.util.ArrayList;
import java.util.HashMap;

import junit.framework.TestCase;
import br.unicamp.replica.ReplicaException;
import br.unicamp.replica.common.TestProcessId;
import br.unicamp.replica.common.TestTransport;
import br.unicamp.replica.common.Transport;

public class PaxosProposerTest extends TestCase {

    protected void setUp() {
    }

    public void testLastVoteCounting() throws InterruptedException {
        Ballot e = new Ballot(Ballot.WAITING_PREV_VOTE, null);
        BallotNumber b1 = new BallotNumber(new TestProcessId(1), 23);
        BallotNumber b2 = new BallotNumber(new TestProcessId(1), 5);
        BallotNumber b3 = new BallotNumber(new TestProcessId(2), 23);
        Proposal p1 = new Proposal(new TestProcessId(2), 1, new Integer(666));
        Proposal p2 = new Proposal(new TestProcessId(3), 1, new Integer(42));
        Proposal p3 = new Proposal(new TestProcessId(3), 2, new Integer(69));
        Vote v1 = new Vote(b1, p1);
        Vote v2 = new Vote(b2, p2);
        Vote v3 = new Vote(b3, p3);

        long timestamp = e.getTimestamp();
        Thread.sleep(10);
        assertEquals(0, e.receivedLastVote());
        assertNull(e.getWinningProposal());
        e.registerLastVote(new TestProcessId(2), v1);
        assertEquals(1, e.receivedLastVote());
        assertEquals(p1, e.getWinningProposal());
        assertEquals(new Integer(666), e.getWinningProposal().getMessage());
        e.registerLastVote(new TestProcessId(2), v1);
        assertEquals(1, e.receivedLastVote());
        assertEquals(p1, e.getWinningProposal());
        assertEquals(new Integer(666), e.getWinningProposal().getMessage());
        e.registerLastVote(new TestProcessId(3), v2);
        assertEquals(2, e.receivedLastVote());
        assertEquals(p1, e.getWinningProposal());
        assertEquals(new Integer(666), e.getWinningProposal().getMessage());
        e.registerLastVote(new TestProcessId(4), v3);
        assertEquals(3, e.receivedLastVote());
        assertEquals(p3, e.getWinningProposal());
        assertEquals(new Integer(69), e.getWinningProposal().getMessage());
        assertTrue(timestamp < e.getTimestamp());
    }
    
    public void testLastVoteWithNulls() {
        Proposal p = new Proposal(new TestProcessId(2), 1, new Integer(666));
        Ballot e = new Ballot(Ballot.WAITING_PREV_VOTE, p);
        
        e.registerLastVote(new TestProcessId(2), null);
        assertEquals(1, e.receivedLastVote());
        assertEquals(p, e.getWinningProposal());
    }
    
    public void testVotedCounting() throws InterruptedException {
        Ballot e = new Ballot(Ballot.WAITING_VOTED, null);

        assertEquals(0, e.receivedVoted());
        e.registerVoted(new TestProcessId(2));
        assertEquals(1, e.receivedVoted());
        long timestamp = e.getTimestamp();
        Thread.sleep(10);
        e.registerVoted(new TestProcessId(2));
        assertEquals(1, e.receivedVoted());
        assertTrue(timestamp == e.getTimestamp());
        e.registerVoted(new TestProcessId(3));
        assertEquals(2, e.receivedVoted());
        assertTrue(timestamp < e.getTimestamp());
    }

    public void testActivation() throws ReplicaException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        Proposer proposer = new Proposer(t, l, 2, 1000);
        
        proposer.activate();
        BallotNumber nextBallot = l.getInactiveLastTried();
        long decreeNumber = l.lastActiveDecree() + 1;
        PaxosMessage m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.NEXT_BALLOT_INACTIVE, m.getType());
        assertEquals(decreeNumber, m.getDecreeNumber());
        assertEquals(nextBallot, m.getBallotNumber());
        assertNull(m.getVote());
        assertNull(m.getProposal());
        
        HashMap extraData = new HashMap();
        extraData.put(PaxosMessage.EXTRA_MESSAGES, new ArrayList());
        m = new PaxosMessage(PaxosMessage.LAST_VOTE_INACTIVE,
                Ledger.NULL_COUNTER, nextBallot, null, null, extraData);
        proposer.processMessage(m, new TestProcessId(1));
        proposer.processMessage(m, new TestProcessId(2));
        Proposal p = new Proposal(t.getId(), 1, new Integer(666));
        m = new PaxosMessage(PaxosMessage.PASS, decreeNumber, null, null, p);
        proposer.processMessage(m, t.getId());
        m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.BEGIN_BALLOT, m.getType());
        assertEquals(decreeNumber, m.getDecreeNumber());
        assertEquals(nextBallot, m.getBallotNumber());
        assertEquals(p, m.getProposal());
    }
    
    public void testFastVoteSequence() throws ReplicaException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        Proposer proposer = activate(t, l);
        BallotNumber nextBallot = l.getInactiveLastTried();
        long decreeNumber = l.lastActiveDecree() + 1;
        Proposal p = new Proposal(t.getId(), 1, new Integer(666));
        
        PaxosMessage m = 
            new PaxosMessage(PaxosMessage.PASS, decreeNumber, null, null, p);
        proposer.processMessage(m, t.getId());
        m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.BEGIN_BALLOT, m.getType());
        assertEquals(decreeNumber, m.getDecreeNumber());
        assertEquals(nextBallot, m.getBallotNumber());
        assertNull(m.getVote());
        assertEquals(p, m.getProposal());
        
        m = new PaxosMessage(PaxosMessage.VOTED, decreeNumber, nextBallot,
                null, null);
        proposer.processMessage(m, t.getId());
        assertNull(t.receiveMessage());
        proposer.processMessage(m, t.getId());
        assertNull(t.receiveMessage());
        proposer.processMessage(m, new TestProcessId(2));
        m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.SUCCESS, m.getType());
        assertEquals(decreeNumber, m.getDecreeNumber());
        assertNull(m.getBallotNumber());
        assertNull(m.getVote());
        assertEquals(p, m.getProposal());
        assertEquals(p, l.read(decreeNumber));
    }

    public void testSlowVoteSequence() throws ReplicaException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        Proposer proposer = activate(t, l);
    
        // Start ballot
        
        // lastvoted
        
        // Voted?
    }
    
    private static Proposer activate(Transport transport, Ledger ledger)
            throws ReplicaException {
        Proposer proposer = new Proposer(transport, ledger, 2, 1000);
        proposer.activate();
        PaxosMessage m = (PaxosMessage) transport.receiveMessage().getPayload();
        HashMap extraData = new HashMap();
        extraData.put(PaxosMessage.EXTRA_MESSAGES, new ArrayList());
        m = new PaxosMessage(PaxosMessage.LAST_VOTE_INACTIVE,
                Ledger.NULL_COUNTER, m.getBallotNumber(), null, null, extraData);
        proposer.processMessage(m, new TestProcessId(1));
        proposer.processMessage(m, new TestProcessId(2));
        return proposer;
    }
}
