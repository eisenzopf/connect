/** How NodeClient carries the application functions: the owned Rust helper
 * sends each request once over the configured application HTTP part. */
import type { ApplicationCarrier } from "./application_functions.js";
import { SdkHelper } from "./sdk_helper.js";
export declare function nodeApplicationCarrier(helper: SdkHelper): ApplicationCarrier;
