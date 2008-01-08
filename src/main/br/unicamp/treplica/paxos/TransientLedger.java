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

import java.util.ArrayList;

import br.unicamp.treplica.ProcessId;

/**
 * This class implements a transient version of the paxos ledger. <p>
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class TransientLedger implements Ledger {

    public static final long FIRST_COUNTER = 0;
    
    private ProcessId id;
    private long nextBallotCounter;
    private ArrayList decrees;
    private BallotNumber inactiveLastTried;
    private BallotNumber inactiveNextBallot;
    private long lastActiveDecree;
    private long firstUndecidedDecree;
    private long lastDecidedDecree;
    
    /**
     * Creates a new ledger. <p>
     * 
     * @param id this process id, used to create ballots.
     */
    public TransientLedger(ProcessId id) {
        this.id = id;
        nextBallotCounter = FIRST_COUNTER;
        decrees = new ArrayList();
        inactiveLastTried = null;
        inactiveNextBallot = null;
        lastActiveDecree = NULL_COUNTER;
        firstUndecidedDecree = FIRST_COUNTER;
        lastDecidedDecree = NULL_COUNTER;
    }

    /* (non-Javadoc)
     * @see br.unicamp.treplica.paxos.AbstractLedger#getLastTried(long)
     */
    public BallotNumber getLastTried(long decreeNumber) {
        activateDecree(decreeNumber);
        return ((Decree) decrees.get(decreeNumberToIndex(decreeNumber))).lastTried;
    }
    
    /* (non-Javadoc)
     * @see br.unicamp.treplica.paxos.AbstractLedger#setLastTried(long, br.unicamp.treplica.paxos.BallotNumber)
     */
    public void setLastTried(long decreeNumber, BallotNumber ballot) {
        activateDecree(decreeNumber);
        Decree decree = (Decree) decrees.get(decreeNumberToIndex(decreeNumber));
        decree.lastTried = ballot;
    }

    /* (non-Javadoc)
     * @see br.unicamp.treplica.paxos.AbstractLedger#getInactiveLastTried()
     */
    public BallotNumber getInactiveLastTried() {
        return inactiveLastTried;
    }
    
    /* (non-Javadoc)
     * @see br.unicamp.treplica.paxos.AbstractLedger#setInactiveLastTried(br.unicamp.treplica.paxos.BallotNumber)
     */
    public void setInactiveLastTried(BallotNumber ballot) {
        inactiveLastTried = ballot;
    }
    
    /* (non-Javadoc)
     * @see br.unicamp.treplica.paxos.AbstractLedger#getNextBallot(long)
     */
    public BallotNumber getNextBallot(long decreeNumber) {
        activateDecree(decreeNumber);
        return ((Decree) decrees.get(decreeNumberToIndex(decreeNumber))).nextBallot;
    }
    
    /* (non-Javadoc)
     * @see br.unicamp.treplica.paxos.AbstractLedger#setNextBallot(long, br.unicamp.treplica.paxos.BallotNumber)
     */
    public void setNextBallot(long decreeNumber, BallotNumber ballot) {
        activateDecree(decreeNumber);
        Decree decree = (Decree) decrees.get(decreeNumberToIndex(decreeNumber));
        decree.nextBallot = ballot;
    }
    
    /* (non-Javadoc)
     * @see br.unicamp.treplica.paxos.AbstractLedger#getInactiveNextBallot()
     */
    public BallotNumber getInactiveNextBallot() {
        return inactiveNextBallot;
    }
    
    /* (non-Javadoc)
     * @see br.unicamp.treplica.paxos.AbstractLedger#setInactiveNextBallot(br.unicamp.treplica.paxos.BallotNumber)
     */
    public void setInactiveNextBallot(BallotNumber ballot) {
        inactiveNextBallot = ballot;
    }
    
    /* (non-Javadoc)
     * @see br.unicamp.treplica.paxos.AbstractLedger#getPrevVote(long)
     */
    public Vote getPrevVote(long decreeNumber) {
        Vote vote = null;
        if (isActive(decreeNumber)) {
            vote = ((Decree) decrees.get(decreeNumberToIndex(decreeNumber))).prevVote;
        }
        return vote;
    }
    
    /* (non-Javadoc)
     * @see br.unicamp.treplica.paxos.AbstractLedger#setPrevVote(long, br.unicamp.treplica.paxos.Vote)
     */
    public void setPrevVote(long decreeNumber, Vote vote) {
        if (isActive(decreeNumber)) {
            Decree decree = (Decree) decrees.get(decreeNumberToIndex(decreeNumber));
            decree.prevVote = vote;
        }        
    }
    
    /* (non-Javadoc)
     * @see br.unicamp.treplica.paxos.AbstractLedger#read(long)
     */
    public Proposal read(long decreeNumber) {
        Proposal proposal = null;
        if (isActive(decreeNumber)) {
            proposal = ((Decree) decrees.get(decreeNumberToIndex(decreeNumber))).finalProposal;
        }
        return proposal;
    }

    /* (non-Javadoc)
     * @see br.unicamp.treplica.paxos.AbstractLedger#write(long, br.unicamp.treplica.paxos.Proposal)
     */
    public void write(long decreeNumber, Proposal proposal) {
        activateDecree(decreeNumber);
        Decree decree = (Decree) decrees.get(decreeNumberToIndex(decreeNumber));
        decree.finalProposal = proposal;
        decree.isDecided = true;
        if (decreeNumber == firstUndecidedDecree) {
            firstUndecidedDecree++;
            while (isDecided(firstUndecidedDecree)) {
                firstUndecidedDecree++;
            }
        }
        if (decreeNumber > lastDecidedDecree) {
            lastDecidedDecree = decreeNumber;
        }
    }
    
    /* (non-Javadoc)
     * @see br.unicamp.treplica.paxos.AbstractLedger#generateNextClassicBallotNumber()
     */
    public BallotNumber generateNextClassicBallotNumber() {
        return new BallotNumber(id, nextBallotCounter++);
    }
    
    /* (non-Javadoc)
     * @see br.unicamp.treplica.paxos.AbstractLedger#generateNextFastBallotNumber()
     */
    public BallotNumber generateNextFastBallotNumber() {
        return new BallotNumber(id, nextBallotCounter++, true);
    }
    
    /* (non-Javadoc)
     * @see br.unicamp.treplica.paxos.AbstractLedger#ensureHigherBallotNumber(br.unicamp.treplica.paxos.BallotNumber)
     */
    public void ensureHigherBallotNumber(BallotNumber ballot) {
        if (ballot.getCounter() >= nextBallotCounter) {
            nextBallotCounter = ballot.getCounter() + 1;
        }
    }

    /* (non-Javadoc)
     * @see br.unicamp.treplica.paxos.AbstractLedger#lastActiveDecree()
     */
    public long lastActiveDecree() {
        return lastActiveDecree;
    }
    
    /* (non-Javadoc)
     * @see br.unicamp.treplica.paxos.AbstractLedger#firstUndecidedDecree()
     */
    public long firstUndecidedDecree() {
        return firstUndecidedDecree;
    }
    
    /* (non-Javadoc)
     * @see br.unicamp.treplica.paxos.AbstractLedger#lastDecidedDecree()
     */
    public long lastDecidedDecree() {
        return lastDecidedDecree;
    }

    /* (non-Javadoc)
     * @see br.unicamp.treplica.paxos.AbstractLedger#isActive(long)
     */
    public boolean isActive(long decreeNumber) {
        int index = decreeNumberToIndex(decreeNumber);
        return index < decrees.size() && decrees.get(index) != null;
    }
    
    /* (non-Javadoc)
     * @see br.unicamp.treplica.paxos.AbstractLedger#isDecided(long)
     */
    public boolean isDecided(long decreeNumber) {
        boolean decided = false;
        if (isActive(decreeNumber)) {
            decided = ((Decree) decrees.get(decreeNumberToIndex(decreeNumber))).isDecided;
        }
        return decided;
    }
    
    /**
     * Activates a decree, initializing its data to values consistent with
     * previous promises. <p> 
     * 
     * @param decreeNumber the decree number.
     */
    private void activateDecree(long decreeNumber) {
        if (! isActive(decreeNumber)) {
            Decree decree = new Decree();
            decree.lastTried = inactiveLastTried;
            decree.nextBallot = inactiveNextBallot;
            decree.prevVote = null;
            decree.finalProposal = null;
            decree.isDecided = false;
            int index = decreeNumberToIndex(decreeNumber);
            for (int i = decrees.size(); i <= index; i++) {
                decrees.add(null);
            }
            decrees.set(index, decree);
            if (decreeNumber > lastActiveDecree) {
                lastActiveDecree = decreeNumber;
            }
        }
    }
    
    /**
     * Converts a decree number to the index in local data structure used
     * to store it. <p>
     *   
     * @param decreeNumber the decree number.
     * @return the index in local data structure used to store a decree.
     */
    private int decreeNumberToIndex(long decreeNumber) {
        return (int) decreeNumber;
    }
    
    /**
     * This class holds the data for a decree. <p>
     */
    protected class Decree {
        protected BallotNumber lastTried;
        protected BallotNumber nextBallot;
        protected Vote prevVote;
        protected Proposal finalProposal;
        protected boolean isDecided;
    }
}
