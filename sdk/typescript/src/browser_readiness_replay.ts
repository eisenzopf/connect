/** Most sends of one frozen readiness observation, the first included. */
const MAXIMUM_SENDS = 8;

/** Decides when one frozen readiness observation may be sent again. There is
 * no clock here. A temporary refusal or a missed reply is one event and earns
 * one replay. Each later replay needs a new notice that the original moved.
 * The caller must first read that the same preparation is still pending. */
export class ReadinessReplay {
    private sends = 0;
    private unanswered = false;
    private woken = false;
    /** Call before each send. */
    sending(): void {
        this.sends++;
        this.woken = false;
    }
    /** The server answered, or the original already shows the observation. */
    settled(): void {
        this.unanswered = false;
    }
    /** Temporary refusal, timeout or transport loss; never a refused right. */
    uncertain(): void {
        this.unanswered = true;
        if (this.sends === 1) this.woken = true;
    }
    noticed(): void {
        this.woken = true;
    }
    get due(): boolean {
        return this.unanswered && this.woken && this.sends < MAXIMUM_SENDS;
    }
}
