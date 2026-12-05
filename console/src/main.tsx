import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import "./index.css";
import { App } from "./App";

import { OfflineProfile } from "./components/OfflineProfile";

const capture = document.getElementById("goose-profile");
if (capture) document.title = "GooseDB query profile";

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    {capture ? <OfflineProfile report={JSON.parse(capture.textContent ?? "{}")} /> : <App />}
  </StrictMode>,
);
