import { eslintCompatPlugin } from "@oxlint/plugins";

import { noServiceConstructorImportsRule } from "./no-service-constructor-imports.ts";
import { noUnownedForkRule } from "./no-unowned-fork.ts";

/** Opt-in Oxlint rules for Effect service and Layer architecture. */
const antiSlopEffectPlugin = eslintCompatPlugin({
	meta: { name: "anti-slop-effect" },
	rules: {
		"no-service-constructor-imports": noServiceConstructorImportsRule,
		"no-unowned-fork": noUnownedForkRule,
	},
});

export default antiSlopEffectPlugin;
