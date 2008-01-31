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

package br.unicamp.treplica.examples;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.Random;

import br.unicamp.treplica.Command;
import br.unicamp.treplica.ReplicatedStateMachine;
import br.unicamp.treplica.TreplicaException;

public class BankRun implements Runnable {
    
    private String type;
    private PositiveBank branch;
    private ReplicatedStateMachine stateMachine;
    
    public BankRun(String type, int nProcesses, String directory)
            throws TreplicaException {
        this.type = type;
        stateMachine = ReplicatedStateMachine.createPaxosRSM(new PositiveBank(),
                500, nProcesses, true, directory);
        branch = (PositiveBank) stateMachine.getStateMachine();
    }
    
    public int getBalance() {
        return branch.getBalance();
    }
    
    public void run() {
        try {
            if ("normal".equals(type)) {
                normalBank();
            } else if ("aw".equals(type)) {
                autoWithdrawBank();
            } else if ("ad".equals(type)) {
                autoDepositBank();
            }
        } catch (TreplicaException e) {
            throw new RuntimeException(e);
        }
    }
    
    private void normalBank() throws TreplicaException {
        BufferedReader terminal =
            new BufferedReader(new InputStreamReader(System.in));
        while (true) {
            System.out.print("> ");
            String operation = null;
            try {
                operation = terminal.readLine();
            } catch (IOException e) {
                e.printStackTrace();
            }
            if (operation == null || operation.length() == 0) {
                continue;
            }
            if ("q".equals(operation)) {
                System.exit(0);
            } else if ('b' == operation.charAt(0)) {
                System.out.println(branch.getBalance());
            } else if ('d' == operation.charAt(0) && operation.length() > 2) {
                Command t =
                    new PositiveBank.DepositCommand(
                            Integer.parseInt(operation.substring(2)));
                stateMachine.execute(t);
            } else if ('w' == operation.charAt(0) && operation.length() > 2) {
                Command t =
                    new PositiveBank.WithdrawCommand(
                            Integer.parseInt(operation.substring(2)));
                stateMachine.execute(t);
            } 
        }
    }

    private void autoWithdrawBank() throws TreplicaException {
        int change = new Random().nextInt(100) + 1;
        System.out.println("My change is: " + change);
        while (true) {
            if (branch.getBalance() > 100) { // Put while here to see sync vs async
                Command t =
                    new PositiveBank.WithdrawCommand(branch.getBalance() - change);
                stateMachine.execute(t);
            }
            synchronized (branch) {
                try {
                    branch.wait();
                } catch (InterruptedException e) {
                }
            }
        }
    }

    private void autoDepositBank() throws TreplicaException {
        for (int i = 0; i < 200; i++) {
            Command t = new PositiveBank.DepositCommand(1000);
            stateMachine.execute(t);
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
            }
        }
    }

    public static void main(String[] args) throws TreplicaException {
        if (args.length != 3 || (!"normal".equals(args[0]) &&
                !"aw".equals(args[0]) && !"ad".equals(args[0]))) {
            System.out.println("Usage: BankRun normal|aw|ad <nprocess> <directory>");
            System.exit(0);
        }
        new BankRun(args[0], Integer.parseInt(args[1]), args[2]).run();
    }
}
