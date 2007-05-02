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

import java.util.HashSet;

import br.unicamp.replica.ProcessId;

/**
 * This class holds the volatile data about a ballot, from the point of view
 * of a learner. Specifically, it counts the VOTED messages received. <p>
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class LearnerBallot {
    
    private HashSet votedQuorum;
    private Proposal winningProposal;
   
    /**
     * Creates the volatile data about a ballot, from the point of view
     * of a learner.
     */
    public LearnerBallot() {
        votedQuorum = new HashSet();
        winningProposal = null;
    }

    /**
     * Registers a voted message. If the process has already sent a
     * voted message for this ballot, this method does nothing. <p>
     * 
     * @param process the process who voted.
     * @param proposal the proposal it voted for.
     */
    public void registerVoted(ProcessId process, Proposal proposal) {
        votedQuorum.add(process);
        winningProposal = proposal;
    }
    
    /**
     * Returns the number of voted messages registered for this ballot. <p>
     * 
     * @return the number of voted messages registered for this ballot.
     */
    public int receivedVoted() {
        return votedQuorum.size();
    }
    
    /**
     * Returns the winning proposal. The winning proposal is present
     * in all voted messages received. <p>
     * 
     * @return the winning proposal.
     */
    public Proposal getWinningProposal() {
        return winningProposal;
    }
    
}
