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

package br.unicamp.treplica.paxos.ledger;

import java.util.Iterator;
import java.util.LinkedList;

import br.unicamp.treplica.paxos.BallotNumber;
import br.unicamp.treplica.paxos.Proposal;
import br.unicamp.treplica.paxos.Vote;

/**
 * This class implements a version of the Paxos ledger that registers the
 * changes that should be made persistent. <p>
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class LoggingLedger implements Ledger {
    private static final long serialVersionUID = 3518490027955837534L;
    
    private TransientLedger ledger;
    private LinkedList<LedgerChange> log;
    
    /**
     * Creates a new ledger. <p>
     * 
     * @param paxosId the id of this Paxos instance, used to create ballots.
     */
    public LoggingLedger(int paxosId) {
        ledger = new TransientLedger(paxosId);
        log = new LinkedList<LedgerChange>();
    }
    
    /**
     * Returns and clears the current log of changes of this ledger. <p>
     * 
     * @return the current log of changes to this ledger.
     */
    public LinkedList<LedgerChange> flushLog() {
        LinkedList<LedgerChange> oldLog = log;
        log = new LinkedList<LedgerChange>();
        return oldLog;
    }

    /**
     * Replays the provided log of changes in this logging ledger. The
     * replayed operations won't appear in the current log of changes of this
     * ledger.<p>
     * 
     * @param changeLog a list of changes to be replayed.
     */
    public void replayLog(LinkedList<LedgerChange> changeLog) {
        for (Iterator<LedgerChange> i = changeLog.iterator(); i.hasNext(); ) {
            LedgerChange change = i.next();
            change.executeOnLedger(ledger);
        }
    }
    
    /* (non-Javadoc)
     * @see Ledger#getPaxosId()
     */
    public int getPaxosId() {
        return ledger.getPaxosId();
    }

    /* (non-Javadoc)
     * @see Ledger#getLastTried(long)
     */
    public BallotNumber getLastTried(long decreeNumber) {
        return ledger.getLastTried(decreeNumber);
    }
    
    /* (non-Javadoc)
     * @see Ledger#setLastTried(long, BallotNumber)
     */
    public void setLastTried(long decreeNumber, BallotNumber ballot) {
        performChange(new SetLastTried(decreeNumber, ballot));
    }

    /* (non-Javadoc)
     * @see Ledger#getInactiveLastTried()
     */
    public BallotNumber getInactiveLastTried() {
        return ledger.getInactiveLastTried();
    }
    
    /* (non-Javadoc)
     * @see Ledger#setInactiveLastTried(BallotNumber)
     */
    public void setInactiveLastTried(BallotNumber ballot) {
        performChange(new SetInactiveLastTried(ballot));
    }
    
    /* (non-Javadoc)
     * @see Ledger#getNextBallot(long)
     */
    public BallotNumber getNextBallot(long decreeNumber) {
        return ledger.getNextBallot(decreeNumber);
    }
    
    /* (non-Javadoc)
     * @see Ledger#setNextBallot(long, BallotNumber)
     */
    public void setNextBallot(long decreeNumber, BallotNumber ballot) {
        performChange(new SetNextBallot(decreeNumber, ballot));
    }
    
    /* (non-Javadoc)
     * @see Ledger#getInactiveNextBallot()
     */
    public BallotNumber getInactiveNextBallot() {
        return ledger.getInactiveNextBallot();
    }
    
    /* (non-Javadoc)
     * @see Ledger#setInactiveNextBallot(BallotNumber)
     */
    public void setInactiveNextBallot(BallotNumber ballot) {
        performChange(new SetInactiveNextBallot(ballot));
    }
    
    /* (non-Javadoc)
     * @see Ledger#getPrevVote(long)
     */
    public Vote getPrevVote(long decreeNumber) {
        return ledger.getPrevVote(decreeNumber);
    }
    
    /* (non-Javadoc)
     * @see Ledger#setPrevVote(long, Vote)
     */
    public void setPrevVote(long decreeNumber, Vote vote) {
        performChange(new SetPrevVote(decreeNumber, vote));
    }
    
    /* (non-Javadoc)
     * @see Ledger#read(long)
     */
    public Proposal read(long decreeNumber) {
        return ledger.read(decreeNumber);
    }

    /* (non-Javadoc)
     * @see Ledger#write(long, Proposal)
     */
    public void write(long decreeNumber, Proposal proposal) {
        performChange(new Write(decreeNumber, proposal));
    }
    
    /* (non-Javadoc)
     * @see Ledger#generateNextClassicBallotNumber()
     */
    public BallotNumber generateNextClassicBallotNumber() {
        return (BallotNumber) performChange(new GenerateNextClassicBallotNumber());
    }
    
    /* (non-Javadoc)
     * @see Ledger#generateNextFastBallotNumber()
     */
    public BallotNumber generateNextFastBallotNumber() {
        return (BallotNumber) performChange(new GenerateNextFastBallotNumber());
    }
    
    /* (non-Javadoc)
     * @see Ledger#ensureHigherBallotNumber(BallotNumber)
     */
    public void ensureHigherBallotNumber(BallotNumber ballot) {
        performChange(new EnsureHigherBallotNumber(ballot));
    }

    /* (non-Javadoc)
     * @see Ledger#lastActiveDecree()
     */
    public long lastActiveDecree() {
        return ledger.lastActiveDecree();
    }
    
    /* (non-Javadoc)
     * @see Ledger#firstUndecidedDecree()
     */
    public long firstUndecidedDecree() {
        return ledger.firstUndecidedDecree();
    }
    
    /* (non-Javadoc)
     * @see Ledger#lastDecidedDecree()
     */
    public long lastDecidedDecree() {
        return ledger.lastDecidedDecree();
    }

    /* (non-Javadoc)
     * @see Ledger#isActive(long)
     */
    public boolean isActive(long decreeNumber) {
        return ledger.isActive(decreeNumber);
    }
    
    /* (non-Javadoc)
     * @see Ledger#isDecided(long)
     */
    public boolean isDecided(long decreeNumber) {
        return ledger.isDecided(decreeNumber);
    }

    /**
     * Performs a change on this ledger. <p>
     * 
     * @param change the change.
     * @return the return value of the change.
     * @see LedgerChange#executeOnLedger(Ledger)
     */
    protected Object performChange(LedgerChange change) {
        log.addLast(change);
        return change.executeOnLedger(ledger);
    }

}
