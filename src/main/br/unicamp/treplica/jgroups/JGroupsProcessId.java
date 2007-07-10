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

package br.unicamp.treplica.jgroups;

import org.jgroups.Address;

import br.unicamp.treplica.ProcessId;

/**
 * This class implements a process id for JGroups. It uses the internal
 * network adress JGroups associates with a channel. <p>
 *
 * @author Gustavo Maciel Dias Vieira
 */
public class JGroupsProcessId implements ProcessId {

    private static final long serialVersionUID = -8884863246292905989L;
    
    private Address address;

    public JGroupsProcessId(Address address) {
        this.address = address;
    }

    /**
     * @see java.lang.Comparable#compareTo(java.lang.Object)
     */
    public int compareTo(Object o) {
        return address.compareTo(((JGroupsProcessId)o).address);
    }

    /**
     * @see java.lang.Object#equals(java.lang.Object)
     */
    public boolean equals(Object o) {
        if (o instanceof JGroupsProcessId) {
            return address.equals(((JGroupsProcessId)o).address);
        }
        return false;
    }

    /**
     * @see Object#hashCode()
     */
    public int hashCode() {
        return address.hashCode();
    }
    
}
